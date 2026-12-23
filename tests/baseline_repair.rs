//! Deterministic fake-peer tests for the baseline repairs: actor
//! initialization (mining client extraction), the structured-coinbase
//! monitor methods, and echo destroy.
//!
//! A minimal in-process Cap'n Proto node is served over a real UNIX
//! socket, so these tests exercise the full public API end to end.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bitcoin_capnp::BitcoinCapnp;
use bitcoin_capnp::generated::echo_capnp::echo::{
    Client as EchoIpcClient, DestroyResults as EchoDestroyResults, EchoParams, EchoResults,
    Server as EchoServerTrait,
};
use bitcoin_capnp::generated::init_capnp::init::{
    Client as InitIpcClient, ConstructResults as InitConstructResults, MakeEchoResults,
    MakeMiningResults, Server as InitServerTrait,
};
use bitcoin_capnp::generated::mining_capnp::block_template::{
    GetBlockResults, GetCoinbaseTxResults, Server as BlockTemplateServerTrait,
    SubmitSolutionResults,
};
use bitcoin_capnp::generated::mining_capnp::mining::{
    Client as MiningIpcClient, CreateNewBlockResults, GetTipResults, IsInitialBlockDownloadResults,
    IsTestChainResults, Server as MiningServerTrait, WaitTipChangedResults,
};
use bitcoin_capnp::generated::proxy_capnp::thread::Client as ThreadIpcClient;
use bitcoin_capnp::generated::proxy_capnp::thread::Server as ThreadServerTrait;
use bitcoin_capnp::generated::proxy_capnp::thread_map::{
    Client as ThreadMapIpcClient, MakeThreadResults, Server as ThreadMapServerTrait,
};
use capnp::capability::{FromClientHook as _, Promise};
use capnp_rpc::{RpcSystem, rpc_twoparty_capnp, twoparty};
use tokio::net::UnixListener;
use tokio::task::LocalSet;
use tokio_util::compat::*;

#[derive(Clone)]
struct CannedCoinbase {
    version: u32,
    sequence: u32,
    script_sig_prefix: Vec<u8>,
    witness: Option<Vec<u8>>,
    block_reward_remaining: i64,
    required_outputs: Vec<Vec<u8>>,
    lock_time: u32,
}

struct CannedTemplate {
    block: Vec<u8>,
    coinbase: CannedCoinbase,
}

type SharedTemplate = Rc<RefCell<CannedTemplate>>;

const COMMITMENT: [u8; 32] = [
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
    0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26, 0x27, 0x28, 0x29, 0x2a, 0x2b, 0x2c, 0x2d, 0x2e, 0x2f,
];

fn serialize_output(value: i64, script: &[u8]) -> Vec<u8> {
    assert!(script.len() < 0xfd);
    let mut out = value.to_le_bytes().to_vec();
    out.push(script.len() as u8);
    out.extend_from_slice(script);
    out
}

fn commitment_output(commitment: &[u8; 32]) -> Vec<u8> {
    let mut script = vec![0x6a, 0x26, 0xaa, 0x21, 0xa9, 0xed];
    script.extend_from_slice(commitment);
    script.extend_from_slice(&[0x00, 0x00]);
    serialize_output(0, &script)
}

fn payout_output() -> Vec<u8> {
    serialize_output(5_000_000_000, &[0x51])
}

fn present_template() -> CannedTemplate {
    CannedTemplate {
        block: vec![0xaa; 80],
        coinbase: CannedCoinbase {
            version: 2,
            sequence: 0xffff_ffff,
            script_sig_prefix: vec![0x03, 0x01, 0x02, 0x03],
            witness: Some(vec![0x20; 32]),
            block_reward_remaining: 5_000_000_000,
            required_outputs: vec![payout_output(), commitment_output(&COMMITMENT)],
            lock_time: 0,
        },
    }
}

fn expected_coinbase_bytes(coinbase: &CannedCoinbase) -> Vec<u8> {
    fn compact_size(out: &mut Vec<u8>, value: usize) {
        assert!(value < 0xfd);
        out.push(value as u8);
    }
    let mut out = Vec::new();
    out.extend_from_slice(&coinbase.version.to_le_bytes());
    if coinbase.witness.is_some() {
        out.push(0x00);
        out.push(0x01);
    }
    compact_size(&mut out, 1);
    out.extend_from_slice(&[0u8; 32]);
    out.extend_from_slice(&u32::MAX.to_le_bytes());
    compact_size(&mut out, coinbase.script_sig_prefix.len());
    out.extend_from_slice(&coinbase.script_sig_prefix);
    out.extend_from_slice(&coinbase.sequence.to_le_bytes());
    compact_size(&mut out, coinbase.required_outputs.len());
    for output in &coinbase.required_outputs {
        out.extend_from_slice(output);
    }
    if let Some(witness) = &coinbase.witness {
        compact_size(&mut out, 1);
        compact_size(&mut out, witness.len());
        out.extend_from_slice(witness);
    }
    out.extend_from_slice(&coinbase.lock_time.to_le_bytes());
    out
}

// --- Fake node servers ---

struct ThreadServer;

impl ThreadServerTrait for ThreadServer {}

struct ThreadMapServer;

impl ThreadMapServerTrait for ThreadMapServer {
    fn make_thread(
        &mut self,
        _params: bitcoin_capnp::generated::proxy_capnp::thread_map::MakeThreadParams,
        mut results: MakeThreadResults,
    ) -> Promise<(), capnp::Error> {
        let thread_client: ThreadIpcClient = capnp_rpc::new_client(ThreadServer);
        results.get().set_result(thread_client);
        Promise::ok(())
    }
}

struct EchoServer {
    destroyed: Rc<Cell<bool>>,
}

impl EchoServerTrait for EchoServer {
    fn destroy(
        &mut self,
        _params: bitcoin_capnp::generated::echo_capnp::echo::DestroyParams,
        _results: EchoDestroyResults,
    ) -> Promise<(), capnp::Error> {
        self.destroyed.set(true);
        Promise::ok(())
    }

    fn echo(&mut self, params: EchoParams, mut results: EchoResults) -> Promise<(), capnp::Error> {
        let request = match params.get().and_then(|p| p.get_echo()) {
            Ok(text) => match text.to_str() {
                Ok(s) => s.to_owned(),
                Err(e) => return Promise::err(e.into()),
            },
            Err(e) => return Promise::err(e),
        };
        results.get().set_result(&request);
        Promise::ok(())
    }
}

struct BlockTemplateServer {
    template: SharedTemplate,
}

impl BlockTemplateServerTrait for BlockTemplateServer {
    fn get_block(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::block_template::GetBlockParams,
        mut results: GetBlockResults,
    ) -> Promise<(), capnp::Error> {
        let block = self.template.borrow().block.clone();
        results.get().set_result(&block);
        Promise::ok(())
    }

    fn get_coinbase_tx(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::block_template::GetCoinbaseTxParams,
        mut results: GetCoinbaseTxResults,
    ) -> Promise<(), capnp::Error> {
        let coinbase = self.template.borrow().coinbase.clone();
        let mut builder = results.get().init_result();
        builder.set_version(coinbase.version);
        builder.set_sequence(coinbase.sequence);
        builder.set_script_sig_prefix(&coinbase.script_sig_prefix);
        if let Some(witness) = &coinbase.witness {
            builder.set_witness(witness);
        }
        builder.set_block_reward_remaining(coinbase.block_reward_remaining);
        builder.set_lock_time(coinbase.lock_time);
        let mut outputs = builder.init_required_outputs(coinbase.required_outputs.len() as u32);
        for (index, output) in coinbase.required_outputs.iter().enumerate() {
            outputs.set(index as u32, output);
        }
        Promise::ok(())
    }

    fn submit_solution(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::block_template::SubmitSolutionParams,
        mut results: SubmitSolutionResults,
    ) -> Promise<(), capnp::Error> {
        results.get().set_result(true);
        Promise::ok(())
    }
}

struct MiningServer {
    template: SharedTemplate,
}

const TIP_HASH: [u8; 32] = [0x42; 32];
const TIP_HEIGHT: i32 = 100;

impl MiningServerTrait for MiningServer {
    fn is_test_chain(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::mining::IsTestChainParams,
        mut results: IsTestChainResults,
    ) -> Promise<(), capnp::Error> {
        results.get().set_result(true);
        Promise::ok(())
    }

    fn is_initial_block_download(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::mining::IsInitialBlockDownloadParams,
        mut results: IsInitialBlockDownloadResults,
    ) -> Promise<(), capnp::Error> {
        results.get().set_result(false);
        Promise::ok(())
    }

    fn get_tip(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::mining::GetTipParams,
        mut results: GetTipResults,
    ) -> Promise<(), capnp::Error> {
        results.get().set_has_result(true);
        let mut tip = results.get().init_result();
        tip.set_hash(&TIP_HASH);
        tip.set_height(TIP_HEIGHT);
        Promise::ok(())
    }

    fn wait_tip_changed(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::mining::WaitTipChangedParams,
        mut results: WaitTipChangedResults,
    ) -> Promise<(), capnp::Error> {
        let mut tip = results.get().init_result();
        tip.set_hash(&TIP_HASH);
        tip.set_height(TIP_HEIGHT);
        Promise::from_future(async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(())
        })
    }

    fn create_new_block(
        &mut self,
        _params: bitcoin_capnp::generated::mining_capnp::mining::CreateNewBlockParams,
        mut results: CreateNewBlockResults,
    ) -> Promise<(), capnp::Error> {
        let template_client = capnp_rpc::new_client(BlockTemplateServer {
            template: self.template.clone(),
        });
        results.get().set_result(template_client);
        Promise::ok(())
    }
}

struct InitServer {
    template: SharedTemplate,
    destroyed: Rc<Cell<bool>>,
}

impl InitServerTrait for InitServer {
    fn construct(
        &mut self,
        _params: bitcoin_capnp::generated::init_capnp::init::ConstructParams,
        mut results: InitConstructResults,
    ) -> Promise<(), capnp::Error> {
        let thread_map_client: ThreadMapIpcClient = capnp_rpc::new_client(ThreadMapServer);
        results.get().set_thread_map(thread_map_client);
        Promise::ok(())
    }

    fn make_echo(
        &mut self,
        _params: bitcoin_capnp::generated::init_capnp::init::MakeEchoParams,
        mut results: MakeEchoResults,
    ) -> Promise<(), capnp::Error> {
        let echo_client: EchoIpcClient = capnp_rpc::new_client(EchoServer {
            destroyed: self.destroyed.clone(),
        });
        results.get().set_result(echo_client);
        Promise::ok(())
    }

    fn make_mining(
        &mut self,
        _params: bitcoin_capnp::generated::init_capnp::init::MakeMiningParams,
        mut results: MakeMiningResults,
    ) -> Promise<(), capnp::Error> {
        let mining_client: MiningIpcClient = capnp_rpc::new_client(MiningServer {
            template: self.template.clone(),
        });
        results.get().set_result(mining_client);
        Promise::ok(())
    }
}

static SOCKET_COUNTER: AtomicU64 = AtomicU64::new(0);

async fn start_fake_node(template: SharedTemplate, destroyed: Rc<Cell<bool>>) -> PathBuf {
    let unique = SOCKET_COUNTER.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "bitcoin-capnp-baseline-test-{}-{}.sock",
        std::process::id(),
        unique
    ));
    let listener = UnixListener::bind(&path).expect("fake node should bind its socket path");
    tokio::task::spawn_local(async move {
        if let Ok((stream, _)) = listener.accept().await {
            let (reader, writer) = stream.into_split();
            let network = Box::new(twoparty::VatNetwork::new(
                reader.compat(),
                writer.compat_write(),
                rpc_twoparty_capnp::Side::Server,
                Default::default(),
            ));
            let init_client: InitIpcClient = capnp_rpc::new_client(InitServer {
                template,
                destroyed,
            });
            let bootstrap = capnp::capability::Client::new(init_client.into_client_hook());
            let rpc_system = RpcSystem::new(network, Some(bootstrap));
            let _ = rpc_system.await;
        }
    });
    path
}

#[tokio::test(flavor = "current_thread")]
async fn initialization_extracts_mining_and_processes_requests() {
    let destroyed = Rc::new(Cell::new(false));
    let template = Rc::new(RefCell::new(present_template()));
    let local = LocalSet::new();
    local
        .run_until(async {
            let path = start_fake_node(template, destroyed.clone()).await;
            let ipc = BitcoinCapnp::new(&path);

            assert!(
                ipc.mining
                    .is_test_chain()
                    .await
                    .expect("is_test_chain succeeds"),
                "mining client extracted during init must answer requests"
            );
            assert!(
                !ipc.mining
                    .is_initial_block_download()
                    .await
                    .expect("is_initial_block_download succeeds")
            );
            let tip = ipc
                .mining
                .get_tip()
                .await
                .expect("get_tip succeeds")
                .expect("fake node reports a tip");
            assert_eq!(tip.hash, TIP_HASH.to_vec());
            assert_eq!(tip.height, TIP_HEIGHT);

            let cancel = tokio_util::sync::CancellationToken::new();
            assert_eq!(
                ipc.echo.echo("hello", cancel).await.expect("echo succeeds"),
                "hello"
            );
            ipc.echo.destroy().await.expect("echo destroy succeeds");
            assert!(destroyed.get(), "server must observe the destroy call");

            let _ = std::fs::remove_file(&path);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn coinbase_methods_with_present_commitment() {
    let template = Rc::new(RefCell::new(present_template()));
    let expected_coinbase = expected_coinbase_bytes(&template.borrow().coinbase);
    let expected_block = template.borrow().block.clone();
    let local = LocalSet::new();
    local
        .run_until(async {
            let path = start_fake_node(template, Rc::new(Cell::new(false))).await;
            let ipc = BitcoinCapnp::new(&path);
            let monitor = ipc
                .mining
                .start_monitoring(1, 1)
                .await
                .expect("start_monitoring succeeds");

            assert_eq!(
                monitor
                    .get_coinbase_tx()
                    .await
                    .expect("get_coinbase_tx succeeds"),
                expected_coinbase
            );
            assert_eq!(
                monitor
                    .fetch_block_template()
                    .await
                    .expect("fetch_block_template succeeds"),
                (expected_block.clone(), expected_coinbase)
            );
            assert_eq!(
                monitor
                    .get_coinbase_commitment()
                    .await
                    .expect("get_coinbase_commitment succeeds"),
                COMMITMENT.to_vec()
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index()
                    .await
                    .expect("get_witness_commitment_index succeeds"),
                1
            );
            assert!(
                monitor
                    .submit_solution(2, 1_700_000_000, 0, &[0u8; 4])
                    .await
                    .expect("submit_solution succeeds")
            );

            let _ = std::fs::remove_file(&path);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn coinbase_methods_without_commitment_or_witness() {
    let mut canned = present_template();
    canned.coinbase.witness = None;
    canned.coinbase.required_outputs = vec![payout_output()];
    let template = Rc::new(RefCell::new(canned));
    let expected_coinbase = expected_coinbase_bytes(&template.borrow().coinbase);
    let local = LocalSet::new();
    local
        .run_until(async {
            let path = start_fake_node(template, Rc::new(Cell::new(false))).await;
            let ipc = BitcoinCapnp::new(&path);
            let monitor = ipc
                .mining
                .start_monitoring(1, 1)
                .await
                .expect("start_monitoring succeeds");

            assert_eq!(
                monitor
                    .get_coinbase_tx()
                    .await
                    .expect("get_coinbase_tx succeeds"),
                expected_coinbase,
                "absent witness must not emit the segwit marker/flag"
            );
            assert_eq!(
                monitor
                    .get_coinbase_commitment()
                    .await
                    .expect("get_coinbase_commitment succeeds"),
                Vec::<u8>::new(),
                "absent commitment yields empty bytes"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index()
                    .await
                    .expect("get_witness_commitment_index succeeds"),
                -1,
                "absent commitment yields index -1"
            );

            let _ = std::fs::remove_file(&path);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_required_outputs_never_match_commitment() {
    let mut truncated = serialize_output(0, &[0x6a, 0x26, 0xaa, 0x21]);
    truncated.truncate(10);
    let short_garbage = vec![0x01, 0x02, 0x03];

    let mut canned = present_template();
    canned.coinbase.required_outputs = vec![
        short_garbage.clone(),
        truncated.clone(),
        commitment_output(&COMMITMENT),
    ];
    let template = Rc::new(RefCell::new(canned));
    let local = LocalSet::new();
    local
        .run_until(async {
            let path = start_fake_node(template.clone(), Rc::new(Cell::new(false))).await;
            let ipc = BitcoinCapnp::new(&path);
            let monitor = ipc
                .mining
                .start_monitoring(1, 1)
                .await
                .expect("start_monitoring succeeds");

            assert_eq!(
                monitor
                    .get_witness_commitment_index()
                    .await
                    .expect("index succeeds"),
                2,
                "malformed outputs are skipped; valid commitment output matches"
            );
            assert_eq!(
                monitor
                    .get_coinbase_commitment()
                    .await
                    .expect("commitment succeeds"),
                COMMITMENT.to_vec()
            );

            template.borrow_mut().coinbase.required_outputs = vec![short_garbage, truncated];
            assert_eq!(
                monitor
                    .get_witness_commitment_index()
                    .await
                    .expect("index succeeds after mutation"),
                -1
            );
            assert_eq!(
                monitor
                    .get_coinbase_commitment()
                    .await
                    .expect("commitment succeeds after mutation"),
                Vec::<u8>::new()
            );

            let _ = std::fs::remove_file(&path);
        })
        .await;
}
