//! Deterministic fake-peer tests for the baseline repairs: actor
//! initialization (mining client extraction), the structured-coinbase
//! monitor methods, and echo destroy.
//!
//! A minimal in-process Cap'n Proto node is served over a real UNIX
//! socket, so these tests exercise the full public API end to end. The
//! fake servers reject calls whose thread context was not set, so
//! dropping context setup in the client fails these tests. Coinbase
//! assertions deserialize the assembled bytes with rust-bitcoin and
//! check consensus fields independently of the production assembler.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bitcoin::{Amount, OutPoint, ScriptBuf, Transaction, TxOut, consensus};
use bitcoin_capnp::BitcoinCapnp;
use bitcoin_capnp::BitcoinCapnpError;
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
use bitcoin_capnp::generated::proxy_capnp::context;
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
const COMMITMENT_B: [u8; 32] = [0x77; 32];
const WITNESS: [u8; 32] = [0x20; 32];
const PAYOUT_SCRIPT: [u8; 1] = [0x51];
const EXTRA_NONCE: [u8; 2] = [0xaa, 0xbb];
const BLOCK_REWARD: i64 = 5_000_000_000;
const SCRIPT_PREFIX: [u8; 4] = [0x03, 0x01, 0x02, 0x03];

fn canned_output(value_sat: u64, script: &[u8]) -> Vec<u8> {
    consensus::serialize(&TxOut {
        value: Amount::from_sat(value_sat),
        script_pubkey: ScriptBuf::from_bytes(script.to_vec()),
    })
}

fn commitment_script(commitment: &[u8; 32]) -> Vec<u8> {
    let mut script = vec![0x6a, 0x24, 0xaa, 0x21, 0xa9, 0xed];
    script.extend_from_slice(commitment);
    script
}

fn commitment_output(commitment: &[u8; 32]) -> Vec<u8> {
    canned_output(0, &commitment_script(commitment))
}

fn present_template() -> CannedTemplate {
    CannedTemplate {
        block: vec![0xaa; 80],
        coinbase: CannedCoinbase {
            version: 2,
            sequence: 0xffff_ffff,
            script_sig_prefix: SCRIPT_PREFIX.to_vec(),
            witness: Some(WITNESS.to_vec()),
            block_reward_remaining: BLOCK_REWARD,
            required_outputs: vec![commitment_output(&COMMITMENT)],
            lock_time: 0,
        },
    }
}

/// Deserialize assembled coinbase bytes with rust-bitcoin (full
/// consumption enforced by `consensus::deserialize`) and check every
/// consensus field against the canned structured data.
fn assert_coinbase_fields(
    bytes: &[u8],
    canned: &CannedCoinbase,
    payout_script: &[u8],
    extra_nonce: &[u8],
) {
    let tx: Transaction =
        consensus::deserialize(bytes).expect("assembled bytes must decode as a transaction");
    assert_eq!(consensus::serialize(&tx), bytes, "bytes must be canonical");
    assert_eq!(tx.version.0, canned.version as i32);
    assert_eq!(tx.lock_time.to_consensus_u32(), canned.lock_time);
    assert_eq!(tx.input.len(), 1);
    let input = &tx.input[0];
    assert_eq!(input.previous_output, OutPoint::null());
    let mut expected_script_sig = canned.script_sig_prefix.clone();
    expected_script_sig.extend_from_slice(extra_nonce);
    assert_eq!(input.script_sig.as_bytes(), expected_script_sig.as_slice());
    assert_eq!(input.sequence.to_consensus_u32(), canned.sequence);
    match &canned.witness {
        Some(witness) => assert_eq!(input.witness.to_vec(), vec![witness.clone()]),
        None => assert_eq!(input.witness.len(), 0),
    }
    assert_eq!(tx.output.len(), 1 + canned.required_outputs.len());
    assert_eq!(
        tx.output[0].value.to_sat(),
        canned.block_reward_remaining as u64
    );
    assert_eq!(tx.output[0].script_pubkey.as_bytes(), payout_script);
    for (actual, raw) in tx.output[1..].iter().zip(&canned.required_outputs) {
        assert_eq!(consensus::serialize(actual), raw.as_slice());
    }
}

fn expect_invalid_coinbase<T>(result: Result<T, BitcoinCapnpError>, what: &str) {
    match result {
        Ok(_) => panic!("expected InvalidCoinbaseData for {what}, got Ok"),
        Err(BitcoinCapnpError::InvalidCoinbaseData(message)) => {
            assert!(
                !message.is_empty(),
                "error for {what} should explain itself"
            );
        }
        Err(e) => panic!("expected InvalidCoinbaseData for {what}, got {e}"),
    }
}

/// The Bitcoin Core proxy model requires every mining/echo call to carry
/// a thread context. Fake servers enforce it so client regressions fail.
fn require_thread_context(ctx: capnp::Result<context::Reader<'_>>) -> Result<(), capnp::Error> {
    let ctx = ctx?;
    if ctx.has_thread() {
        Ok(())
    } else {
        Err(capnp::Error::failed(
            "missing thread context on IPC request".to_string(),
        ))
    }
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
        params: bitcoin_capnp::generated::echo_capnp::echo::DestroyParams,
        _results: EchoDestroyResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        self.destroyed.set(true);
        Promise::ok(())
    }

    fn echo(&mut self, params: EchoParams, mut results: EchoResults) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
        params: bitcoin_capnp::generated::mining_capnp::block_template::GetBlockParams,
        mut results: GetBlockResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        let block = self.template.borrow().block.clone();
        results.get().set_result(&block);
        Promise::ok(())
    }

    fn get_coinbase_tx(
        &mut self,
        params: bitcoin_capnp::generated::mining_capnp::block_template::GetCoinbaseTxParams,
        mut results: GetCoinbaseTxResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
        params: bitcoin_capnp::generated::mining_capnp::block_template::SubmitSolutionParams,
        mut results: SubmitSolutionResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
        params: bitcoin_capnp::generated::mining_capnp::mining::IsTestChainParams,
        mut results: IsTestChainResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        results.get().set_result(true);
        Promise::ok(())
    }

    fn is_initial_block_download(
        &mut self,
        params: bitcoin_capnp::generated::mining_capnp::mining::IsInitialBlockDownloadParams,
        mut results: IsInitialBlockDownloadResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        results.get().set_result(false);
        Promise::ok(())
    }

    fn get_tip(
        &mut self,
        params: bitcoin_capnp::generated::mining_capnp::mining::GetTipParams,
        mut results: GetTipResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        results.get().set_has_result(true);
        let mut tip = results.get().init_result();
        tip.set_hash(&TIP_HASH);
        tip.set_height(TIP_HEIGHT);
        Promise::ok(())
    }

    fn wait_tip_changed(
        &mut self,
        params: bitcoin_capnp::generated::mining_capnp::mining::WaitTipChangedParams,
        mut results: WaitTipChangedResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
        params: bitcoin_capnp::generated::mining_capnp::mining::CreateNewBlockParams,
        mut results: CreateNewBlockResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
        params: bitcoin_capnp::generated::init_capnp::init::MakeEchoParams,
        mut results: MakeEchoResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
        let echo_client: EchoIpcClient = capnp_rpc::new_client(EchoServer {
            destroyed: self.destroyed.clone(),
        });
        results.get().set_result(echo_client);
        Promise::ok(())
    }

    fn make_mining(
        &mut self,
        params: bitcoin_capnp::generated::init_capnp::init::MakeMiningParams,
        mut results: MakeMiningResults,
    ) -> Promise<(), capnp::Error> {
        if let Err(e) = require_thread_context(params.get().and_then(|p| p.get_context())) {
            return Promise::err(e);
        }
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
            let changed_tip = ipc
                .mining
                .wait_tip_changed(&TIP_HASH.to_vec(), 1000.0)
                .await
                .expect("wait_tip_changed succeeds");
            assert_eq!(changed_tip.hash, TIP_HASH.to_vec());
            assert_eq!(changed_tip.height, TIP_HEIGHT);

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
    let expected_block = template.borrow().block.clone();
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

            let coinbase = monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &EXTRA_NONCE)
                .await
                .expect("get_coinbase_tx succeeds");
            assert_coinbase_fields(
                &coinbase,
                &template.borrow().coinbase,
                &PAYOUT_SCRIPT,
                &EXTRA_NONCE,
            );

            // Known-vector check: literal expected layout for this fixture.
            let mut expected = Vec::new();
            expected.extend_from_slice(&[0x02, 0x00, 0x00, 0x00]);
            expected.extend_from_slice(&[0x00, 0x01]);
            expected.push(0x01);
            expected.extend_from_slice(&[0u8; 32]);
            expected.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]);
            expected.push(0x06);
            expected.extend_from_slice(&SCRIPT_PREFIX);
            expected.extend_from_slice(&EXTRA_NONCE);
            expected.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]);
            expected.push(0x02);
            expected.extend_from_slice(&BLOCK_REWARD.to_le_bytes());
            expected.push(0x01);
            expected.extend_from_slice(&PAYOUT_SCRIPT);
            expected.extend_from_slice(&[0u8; 8]);
            expected.push(0x26);
            expected.extend_from_slice(&commitment_script(&COMMITMENT));
            expected.push(0x01);
            expected.push(0x20);
            expected.extend_from_slice(&WITNESS);
            expected.extend_from_slice(&[0u8; 4]);
            assert_eq!(coinbase, expected);

            let (block, fetched_coinbase) = monitor
                .fetch_block_template(&PAYOUT_SCRIPT, &EXTRA_NONCE)
                .await
                .expect("fetch_block_template succeeds");
            assert_eq!(block, expected_block);
            assert_eq!(fetched_coinbase, coinbase);

            assert_eq!(
                monitor
                    .get_coinbase_commitment(&PAYOUT_SCRIPT)
                    .await
                    .expect("get_coinbase_commitment succeeds"),
                COMMITMENT.to_vec()
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&PAYOUT_SCRIPT)
                    .await
                    .expect("get_witness_commitment_index succeeds"),
                1,
                "payout is index 0, so the sole required output is final index 1"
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
    canned.coinbase.required_outputs = vec![canned_output(12345, &[0x51])];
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

            let coinbase = monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[])
                .await
                .expect("get_coinbase_tx succeeds");
            assert_coinbase_fields(&coinbase, &template.borrow().coinbase, &PAYOUT_SCRIPT, &[]);
            assert_eq!(
                monitor
                    .get_coinbase_commitment(&PAYOUT_SCRIPT)
                    .await
                    .expect("get_coinbase_commitment succeeds"),
                Vec::<u8>::new(),
                "absent commitment yields empty bytes"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&PAYOUT_SCRIPT)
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
async fn commitment_extended_trailing_and_multiple_matches() {
    let template = Rc::new(RefCell::new(present_template()));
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

            let mut extended_script = commitment_script(&COMMITMENT);
            extended_script.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
            template.borrow_mut().coinbase.required_outputs =
                vec![canned_output(0, &extended_script)];
            assert_eq!(
                monitor
                    .get_coinbase_commitment(&PAYOUT_SCRIPT)
                    .await
                    .expect("extended commitment succeeds"),
                COMMITMENT.to_vec(),
                "trailing bytes after the commitment are permitted"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&PAYOUT_SCRIPT)
                    .await
                    .expect("extended index succeeds"),
                1
            );

            template.borrow_mut().coinbase.required_outputs = vec![
                commitment_output(&COMMITMENT),
                canned_output(777, &[0x51]),
                commitment_output(&COMMITMENT_B),
            ];
            assert_eq!(
                monitor
                    .get_coinbase_commitment(&PAYOUT_SCRIPT)
                    .await
                    .expect("multiple commitments succeed"),
                COMMITMENT_B.to_vec(),
                "the highest matching required output wins"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&PAYOUT_SCRIPT)
                    .await
                    .expect("multiple index succeeds"),
                3,
                "required index 2 plus the payout at index 0 is final index 3"
            );

            template.borrow_mut().coinbase.required_outputs = vec![canned_output(5, &[0x51])];
            let payout_commitment_script = commitment_script(&COMMITMENT);
            assert_eq!(
                monitor
                    .get_coinbase_commitment(&payout_commitment_script)
                    .await
                    .expect("payout-only commitment succeeds"),
                COMMITMENT.to_vec(),
                "the payout output itself is searched"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&payout_commitment_script)
                    .await
                    .expect("payout-only index succeeds"),
                0,
                "a payout-only match is final index 0"
            );

            template.borrow_mut().coinbase.required_outputs =
                vec![commitment_output(&COMMITMENT_B)];
            assert_eq!(
                monitor
                    .get_coinbase_commitment(&payout_commitment_script)
                    .await
                    .expect("payout-versus-required commitment succeeds"),
                COMMITMENT_B.to_vec(),
                "a later required match outranks the payout match"
            );
            assert_eq!(
                monitor
                    .get_witness_commitment_index(&payout_commitment_script)
                    .await
                    .expect("payout-versus-required index succeeds"),
                1
            );

            let _ = std::fs::remove_file(&path);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn coinbase_validation_errors() {
    let template = Rc::new(RefCell::new(present_template()));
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
            let coinbase_call = |monitor: &bitcoin_capnp::MonitorClient| {
                let monitor = monitor.clone();
                async move { monitor.get_coinbase_tx(&PAYOUT_SCRIPT, &[]).await }
            };

            for bad_witness in [Vec::new(), vec![0x20; 31], vec![0x20; 33]] {
                template.borrow_mut().coinbase.witness = Some(bad_witness);
                expect_invalid_coinbase(
                    coinbase_call(&monitor).await,
                    "present witness not exactly 32 bytes",
                );
            }
            template.borrow_mut().coinbase.witness = Some(WITNESS.to_vec());

            template.borrow_mut().coinbase.script_sig_prefix = vec![0x01];
            expect_invalid_coinbase(
                coinbase_call(&monitor).await,
                "one-byte scriptSig with empty extra nonce",
            );
            let one_byte = monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[0xaa])
                .await
                .expect("one-byte prefix plus one nonce byte is a valid 2-byte scriptSig");
            assert_coinbase_fields(
                &one_byte,
                &template.borrow().coinbase,
                &PAYOUT_SCRIPT,
                &[0xaa],
            );

            template.borrow_mut().coinbase.script_sig_prefix = vec![0x51; 100];
            expect_invalid_coinbase(
                monitor.get_coinbase_tx(&PAYOUT_SCRIPT, &[0xaa]).await,
                "scriptSig over 100 bytes",
            );
            template.borrow_mut().coinbase.script_sig_prefix = vec![0x51; 99];
            monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[0xaa])
                .await
                .expect("99-byte prefix plus one nonce byte is exactly 100 bytes");
            template.borrow_mut().coinbase.script_sig_prefix = SCRIPT_PREFIX.to_vec();

            template.borrow_mut().coinbase.block_reward_remaining = -1;
            expect_invalid_coinbase(coinbase_call(&monitor).await, "negative reward");
            template.borrow_mut().coinbase.block_reward_remaining = 2_100_000_000_000_001;
            expect_invalid_coinbase(coinbase_call(&monitor).await, "reward over MAX_MONEY");
            template.borrow_mut().coinbase.block_reward_remaining = BLOCK_REWARD;

            // Raw signed -1 required-output value (eight 0xff bytes)
            // decodes as a huge unsigned Amount and must be rejected by
            // every affected method.
            let mut raw_negative = vec![0xff; 8];
            raw_negative.extend_from_slice(&[0x01, 0x51]);
            template.borrow_mut().coinbase.required_outputs = vec![raw_negative];
            expect_invalid_coinbase(
                coinbase_call(&monitor).await,
                "raw -1 required output value",
            );
            expect_invalid_coinbase(
                monitor.get_coinbase_commitment(&PAYOUT_SCRIPT).await,
                "raw -1 required output value",
            );
            expect_invalid_coinbase(
                monitor.get_witness_commitment_index(&PAYOUT_SCRIPT).await,
                "raw -1 required output value",
            );

            let mut raw_over_max = 2_100_000_000_000_001i64.to_le_bytes().to_vec();
            raw_over_max.extend_from_slice(&[0x01, 0x51]);
            template.borrow_mut().coinbase.required_outputs = vec![raw_over_max];
            expect_invalid_coinbase(
                coinbase_call(&monitor).await,
                "required output value over MAX_MONEY",
            );
            expect_invalid_coinbase(
                monitor.get_coinbase_commitment(&PAYOUT_SCRIPT).await,
                "required output value over MAX_MONEY",
            );
            expect_invalid_coinbase(
                monitor.get_witness_commitment_index(&PAYOUT_SCRIPT).await,
                "required output value over MAX_MONEY",
            );

            // Cumulative final total: exactly MAX_MONEY succeeds,
            // MAX_MONEY + 1 fails through every affected method.
            template.borrow_mut().coinbase.block_reward_remaining = 2_100_000_000_000_000 - 1;
            template.borrow_mut().coinbase.required_outputs = vec![canned_output(1, &[0x51])];
            let exact_max = monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[])
                .await
                .expect("final total of exactly MAX_MONEY is valid");
            let exact_tx: Transaction =
                consensus::deserialize(&exact_max).expect("exact-max coinbase decodes");
            assert_eq!(
                exact_tx
                    .output
                    .iter()
                    .map(|o| o.value.to_sat())
                    .sum::<u64>(),
                2_100_000_000_000_000
            );
            template.borrow_mut().coinbase.required_outputs = vec![canned_output(2, &[0x51])];
            expect_invalid_coinbase(coinbase_call(&monitor).await, "final total MAX_MONEY + 1");
            expect_invalid_coinbase(
                monitor.get_coinbase_commitment(&PAYOUT_SCRIPT).await,
                "final total MAX_MONEY + 1",
            );
            expect_invalid_coinbase(
                monitor.get_witness_commitment_index(&PAYOUT_SCRIPT).await,
                "final total MAX_MONEY + 1",
            );
            template.borrow_mut().coinbase.block_reward_remaining = BLOCK_REWARD;
            template.borrow_mut().coinbase.required_outputs = vec![commitment_output(&COMMITMENT)];

            let valid_output = commitment_output(&COMMITMENT);
            let mut truncated = valid_output.clone();
            truncated.pop();
            let mut trailing = valid_output.clone();
            trailing.push(0x00);
            let mut non_canonical = 0u64.to_le_bytes().to_vec();
            non_canonical.extend_from_slice(&[0xfd, 0x26, 0x00]);
            non_canonical.extend_from_slice(&commitment_script(&COMMITMENT));
            for (what, outputs) in [
                ("truncated required output", vec![truncated]),
                ("trailing required output", vec![trailing]),
                (
                    "non-canonical CompactSize required output",
                    vec![non_canonical],
                ),
            ] {
                template.borrow_mut().coinbase.required_outputs = outputs;
                expect_invalid_coinbase(coinbase_call(&monitor).await, what);
                expect_invalid_coinbase(
                    monitor.get_coinbase_commitment(&PAYOUT_SCRIPT).await,
                    what,
                );
                expect_invalid_coinbase(
                    monitor.get_witness_commitment_index(&PAYOUT_SCRIPT).await,
                    what,
                );
            }

            // CompactSize boundaries: 252-byte script (1-byte length) and
            // 253-byte script (0xfd + u16 length) are canonical successes;
            // 253 encoded with 0xfe + u32 is non-canonical and rejected.
            let script_252 = vec![0x51; 252];
            template.borrow_mut().coinbase.required_outputs = vec![canned_output(0, &script_252)];
            monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[])
                .await
                .expect("252-byte script output is canonical");
            let script_253 = vec![0x51; 253];
            template.borrow_mut().coinbase.required_outputs = vec![canned_output(0, &script_253)];
            monitor
                .get_coinbase_tx(&PAYOUT_SCRIPT, &[])
                .await
                .expect("253-byte script output with 0xfd encoding is canonical");
            let mut wide = 0u64.to_le_bytes().to_vec();
            wide.push(0xfe);
            wide.extend_from_slice(&253u32.to_le_bytes());
            wide.extend_from_slice(&script_253);
            template.borrow_mut().coinbase.required_outputs = vec![wide];
            expect_invalid_coinbase(
                coinbase_call(&monitor).await,
                "253-byte script with non-canonical 0xfe length",
            );

            let _ = std::fs::remove_file(&path);
        })
        .await;
}
