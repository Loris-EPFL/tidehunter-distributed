use super::*;
use crate::distributed::codec::BatchLimits;
use crate::distributed::group::GroupLimits;
use crate::distributed::storage::StaticInventory;
use crate::key_shape::{KeySpace, KeyType};
use std::net::TcpStream;
use std::path::Path;
use std::process::Command;

pub(super) mod client;
mod frames;
mod node;

pub(super) use frames::*;
#[path = "reactor/tests/multiplexed.rs"]
pub(in crate::distributed::tcp) mod multiplexed;

/// One owner fixture target for a node partition on loopback TCP.
pub(super) fn live_fixture_target_config(
    partition: &crate::distributed::storage::PartitionConfig,
    state_dir: std::path::PathBuf,
) -> crate::distributed::nvmeof::LiveTargetConfig {
    crate::distributed::nvmeof::LiveTargetConfig {
        address: "127.0.0.1".into(),
        service: 4420,
        transport: crate::distributed::nvmeof::NvmeofTransport::Tcp,
        host_nqn: crate::distributed::tcp::host_identity::effective_host_nqn(
            &partition.inventory.database,
            partition.partition,
        ),
        port_id: 42,
        state_dir,
        commissioning_port_id: 43,
        commissioning_service: 4421,
    }
}

fn shape() -> KeyShape {
    KeyShape::new_single(4, 1, KeyType::uniform(1))
}
pub(super) fn metrics() -> Arc<Metrics> {
    Metrics::new_in_enabled(&prometheus::Registry::new(), false)
}
pub(super) fn config(root: &Path) -> NodeConfig {
    NodeConfig {
        root: root.to_path_buf(),
        shape_yaml: shape().to_yaml().unwrap(),
        partition: PartitionConfig {
            inventory: StaticInventory {
                database: [51; 16],
                epoch: 1,
                segment_generation: 1,
                partitions: vec![2, 5],
            },
            partition: 2,
            batch_limits: BatchLimits {
                max_operations: 8,
                max_encoded_bytes: 2048,
            },
            group_limits: GroupLimits {
                max_batches: 8,
                max_encoded_bytes: 4088,
            },
            fragment_bytes: 4096,
            wal_file_bytes: 8192,
            max_batches: 64,
            max_reference_metadata_bytes: 1024 * 1024,
        },
        // Shared fixture allocates WAL extents lazily in the background
        // preparer; `wal_prewrite` opts into early file allocation at open.
        wal_prewrite: false,
        live_target: None,
    }
}

pub(super) fn batch(config: &NodeConfig, epoch: u64, sequence: u64) -> CompleteBatch {
    let id = BatchId::of_version(
        config.partition.inventory.database,
        BatchVersion { epoch, sequence },
    );
    CompleteBatch::new(
        &shape(),
        id.database,
        BatchVersion { epoch, sequence },
        vec![Mutation::Put {
            keyspace: KeySpace(0),
            key: b"key1"[..].into(),
            value: vec![sequence as u8; 32].into(),
        }],
        config.partition.batch_limits,
    )
    .unwrap()
}

fn openssl(root: &Path, args: &[&str]) {
    let output = Command::new("openssl")
        .current_dir(root)
        .args(args)
        .output()
        .expect("local TLS protocol tests require openssl (no network/download)");
    assert!(
        output.status.success(),
        "openssl: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
pub(super) fn certificates(root: &Path) -> TlsFiles {
    openssl(
        root,
        &[
            "req",
            "-x509",
            "-newkey",
            "ed25519",
            "-nodes",
            "-keyout",
            "ca.pem",
            "-out",
            "ca.der",
            "-outform",
            "DER",
            "-subj",
            "/CN=Tidehunter protocol test CA",
            "-days",
            "1",
        ],
    );
    openssl(
        root,
        &["genpkey", "-algorithm", "ed25519", "-out", "leaf.pem"],
    );
    openssl(
        root,
        &[
            "req",
            "-new",
            "-key",
            "leaf.pem",
            "-out",
            "leaf.csr",
            "-subj",
            "/CN=localhost",
        ],
    );
    fs::write(root.join("extensions"),"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:localhost\n").unwrap();
    openssl(
        root,
        &[
            "x509",
            "-req",
            "-in",
            "leaf.csr",
            "-CA",
            "ca.der",
            "-CAform",
            "DER",
            "-CAkey",
            "ca.pem",
            "-CAcreateserial",
            "-out",
            "leaf.der",
            "-outform",
            "DER",
            "-days",
            "1",
            "-extfile",
            "extensions",
        ],
    );
    openssl(
        root,
        &[
            "pkcs8", "-topk8", "-nocrypt", "-in", "leaf.pem", "-outform", "DER", "-out", "key.der",
        ],
    );
    TlsFiles {
        transport: Default::default(),
        ca: root.join("ca.der"),
        cert: root.join("leaf.der"),
        key: root.join("key.der"),
        server_name: "localhost".into(),
    }
}
