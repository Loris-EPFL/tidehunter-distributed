use super::*;

#[test]
fn live_queue_geometry_defaults_to_four_128_entry_queues() {
    assert_eq!(
        LiveQueueGeometry::default(),
        LiveQueueGeometry {
            io_queues: 4,
            queue_size: 128
        }
    );
}

#[test]
fn live_queue_geometry_validates_all_bounds() {
    assert!(LiveQueueGeometry::default().validate().is_ok());
    for io_queues in [1, 16] {
        for queue_size in [2, 128] {
            assert!(
                LiveQueueGeometry {
                    io_queues,
                    queue_size
                }
                .validate()
                .is_ok()
            );
        }
    }
    for geometry in [
        LiveQueueGeometry {
            io_queues: 0,
            ..Default::default()
        },
        LiveQueueGeometry {
            io_queues: 17,
            ..Default::default()
        },
        LiveQueueGeometry {
            queue_size: 1,
            ..Default::default()
        },
        LiveQueueGeometry {
            queue_size: 129,
            ..Default::default()
        },
    ] {
        assert!(geometry.validate().is_err());
    }
    // An archive controller takes up to 48 queues; a current one stays at 16.
    for (io_queues, archive) in [(17, true), (32, true), (48, true), (49, false)] {
        let geometry = LiveQueueGeometry {
            io_queues,
            queue_size: 64,
        };
        assert!(geometry.validate().is_err(), "{io_queues} write queues");
        assert_eq!(
            geometry.validate_archive().is_ok(),
            archive,
            "{io_queues} archive queues"
        );
    }
    assert!(
        serde_json::from_value::<LiveQueueGeometry>(serde_json::json!({
            "io_queues": 1, "queue_size": 32, "unknown": 0
        }))
        .is_err()
    );
}

#[test]
fn old_connect_target_defaults_geometry_and_pins_connect_options() {
    let mut target: LiveConnectTarget = serde_json::from_value(serde_json::json!({
        "nqn": "nqn.2026-01.test:wal", "uuid": vec![1; 16], "nsid": 1,
        "bytes": 4096, "block_size": 4096, "address": "127.0.0.1",
        "service": 4420, "transport": "tcp"
    }))
    .unwrap();
    assert_eq!(target.geometry, LiveQueueGeometry::default());
    let expected = "nqn=nqn.2026-01.test:wal,transport=tcp,traddr=127.0.0.1,trsvcid=4420,hostnqn=nqn.2026-01.test:host,hostid=02020202-0202-0202-0202-020202020202,ctrl_loss_tmo=0,keep_alive_tmo=5,nr_io_queues=4,queue_size=128";
    assert_eq!(
        connect_options(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            KEEP_ALIVE_TMO_SECS
        ),
        expected
    );
    target.geometry = LiveQueueGeometry {
        io_queues: 1,
        queue_size: 32,
    };
    assert_eq!(
        connect_options(
            &target,
            "nqn.2026-01.test:host",
            [2; 16],
            KEEP_ALIVE_TMO_SECS
        ),
        expected.replace(
            "nr_io_queues=4,queue_size=128",
            "nr_io_queues=1,queue_size=32"
        )
    );
    let other = connect_options(
        &target,
        "nqn.2026-01.test:other-owner",
        [3; 16],
        KEEP_ALIVE_TMO_SECS,
    );
    assert!(other.contains(
        "hostnqn=nqn.2026-01.test:other-owner,hostid=03030303-0303-0303-0303-030303030303"
    ));
    assert!(!other.contains("hostnqn=nqn.2026-01.test:host,"));
}

#[test]
fn vanished_accepts_only_missing_or_torn_down_devices() {
    assert!(vanished(&io::Error::from(io::ErrorKind::NotFound)));
    assert!(vanished(&io::Error::from_raw_os_error(libc::ENOENT)));
    assert!(vanished(&io::Error::from_raw_os_error(libc::ENODEV)));
    assert!(!vanished(&io::Error::from(io::ErrorKind::PermissionDenied)));
    assert!(!vanished(&io::Error::from_raw_os_error(libc::EIO)));
    assert!(!vanished(&io::Error::from_raw_os_error(libc::ENXIO)));
}

#[test]
fn namespace_attribute_disappearance_skips_but_other_errors_fail() {
    let temp = tempdir::TempDir::new("namespace-attribute").unwrap();
    let path = temp.path().join("nsid");
    assert_eq!(scan_attribute(&path).unwrap(), None);
    std::fs::write(&path, "1\n").unwrap();
    assert_eq!(scan_attribute(&path).unwrap().as_deref(), Some("1"));
    assert!(scan_attribute(temp.path()).is_err());
}

#[test]
fn queue_geometry_admission_requires_exact_readable_kernel_attributes() {
    let temp = tempdir::TempDir::new("controller-queues").unwrap();
    let path = temp.path();
    std::fs::write(path.join("queue_count"), "5\n").unwrap();
    std::fs::write(path.join("sqsize"), "127\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default(), None).unwrap(),
        (5, 127)
    );
    for (geometry, count, size) in [
        (
            LiveQueueGeometry {
                io_queues: 1,
                queue_size: 32,
            },
            "2",
            "31",
        ),
        (LiveQueueGeometry::default(), "5", "127"),
    ] {
        std::fs::write(path.join("queue_count"), count).unwrap();
        std::fs::write(path.join("sqsize"), size).unwrap();
        verify_queue_geometry(path, geometry, None).unwrap();
    }

    std::fs::write(path.join("queue_count"), "17\n").unwrap();
    let refused = verify_queue_geometry(path, LiveQueueGeometry::default(), None).unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::InvalidData, "{refused}");
    for setting in ["queue_geometry.io_queues", "archive_io_queues"] {
        assert!(
            refused.to_string().contains(setting),
            "the refusal must name {setting}: {refused}"
        );
    }
    std::fs::write(path.join("queue_count"), "5\n").unwrap();
    std::fs::write(path.join("sqsize"), "31\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default(), None)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    std::fs::write(path.join("sqsize"), "not-a-number\n").unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default(), None)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    std::fs::remove_file(path.join("sqsize")).unwrap();
    assert_eq!(
        verify_queue_geometry(path, LiveQueueGeometry::default(), None)
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
}

/// A host or a target can grant fewer I/O queues than asked: the kernel then
/// creates the controller with fewer. Above the floor such a controller is kept.
#[test]
fn fewer_granted_queues_are_kept_down_to_the_floor() {
    let temp = tempdir::TempDir::new("granted-queues").unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:archive".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: LiveQueueGeometry {
            io_queues: 16,
            queue_size: 64,
        },
    };
    std::fs::write(temp.path().join("sqsize"), "63\n").unwrap();
    for (name, floor, granted, kept) in [
        ("floor", Some(8), 8, true),
        ("above", Some(8), 12, true),
        ("all", Some(8), 16, true),
        ("below", Some(8), 7, false),
        ("more", Some(8), 17, false),
        ("explicit", None, 12, false),
        ("explicit-all", None, 16, true),
    ] {
        let registry = LiveConnectionRegistry::open_with_keep_alive(
            &temp.path().join(name),
            RegistryMode::Retire,
            KEEP_ALIVE_TMO_SECS,
            floor,
        )
        .unwrap();
        std::fs::write(
            temp.path().join("queue_count"),
            format!("{}\n", granted + 1),
        )
        .unwrap();
        let controller = LiveController::deleted_for_test(&registry, temp.path(), &target).unwrap();
        let checked = controller.record_queue_geometry(temp.path());
        assert_eq!(
            checked.is_ok(),
            kept,
            "floor {floor:?}, granted {granted}: {checked:?}"
        );
        // The evidence shows the queues the controller has, not those asked.
        assert_eq!(
            controller
                .resolver()
                .evidence()
                .map(|evidence| evidence.queue_count),
            kept.then_some(granted + 1),
            "floor {floor:?}, granted {granted}"
        );
    }
}

#[test]
fn controller_evidence_is_the_geometry_the_check_observed_and_is_recorded_once() {
    let temp = tempdir::TempDir::new("controller-evidence").unwrap();
    let registry =
        LiveConnectionRegistry::open(&temp.path().join("registry"), RegistryMode::Retire).unwrap();
    let target = LiveConnectTarget {
        nqn: "nqn.2026-01.test:wal".into(),
        uuid: [1; 16],
        nsid: 1,
        bytes: 4096,
        block_size: 4096,
        address: "127.0.0.1".into(),
        service: 4420,
        transport: NvmeofTransport::Tcp,
        geometry: Default::default(),
    };
    let controller = LiveController::deleted_for_test(&registry, temp.path(), &target).unwrap();
    let resolver = controller.resolver();
    assert!(resolver.evidence().is_none());
    // A geometry that differs from the configured one records nothing.
    std::fs::write(temp.path().join("queue_count"), "7\n").unwrap();
    std::fs::write(temp.path().join("sqsize"), "127\n").unwrap();
    assert!(controller.record_queue_geometry(temp.path()).is_err());
    assert!(resolver.evidence().is_none());
    std::fs::write(temp.path().join("queue_count"), "5\n").unwrap();
    controller.record_queue_geometry(temp.path()).unwrap();
    let directory = std::fs::metadata(temp.path()).unwrap();
    let evidence = resolver.evidence().unwrap();
    assert_eq!(
        (
            evidence.queue_count,
            evidence.sqsize,
            evidence.keep_alive_tmo,
            evidence.sysfs_device,
            evidence.sysfs_inode
        ),
        (
            5,
            127,
            KEEP_ALIVE_TMO_SECS,
            directory.dev(),
            directory.ino()
        )
    );
    // A second record would replace what the client verified: it must fail.
    assert!(controller.record_queue_geometry(temp.path()).is_err());
    assert_eq!(resolver.evidence(), Some(evidence));
    let json = serde_json::to_value(evidence).unwrap();
    let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "keep_alive_tmo",
            "queue_count",
            "sqsize",
            "sysfs_device",
            "sysfs_inode"
        ]
    );
}

#[test]
fn namespace_identity_without_a_controller_record_deserializes_as_none() {
    let uuid = vec![1u8; 16];
    let json = serde_json::json!({
        "namespace_path": "/dev/nvme0n1", "controller_instance": 0,
        "nqn": "nqn.2026-01.test:wal", "uuid": uuid, "nsid": 1,
        "bytes": 4096, "block_size": 4096
    });
    let identity: crate::distributed::nvmeof::live_metrics::LiveNamespaceIdentity =
        serde_json::from_value(json).unwrap();
    assert_eq!(identity.controller, None);
}

/// Identify Namespace Identification Descriptor List: a 4-byte descriptor
/// header (`nidt`, `nidl`, two reserved bytes) followed by `nidl` value bytes.
fn descriptors(entries: &[(u8, &[u8])]) -> Vec<u8> {
    let mut buffer = Vec::new();
    for (kind, value) in entries {
        buffer.push(*kind);
        buffer.push(u8::try_from(value.len()).unwrap());
        buffer.extend_from_slice(&[0, 0]);
        buffer.extend_from_slice(value);
    }
    buffer
}

#[test]
fn namespace_uuid_reads_the_uuid_descriptor_after_its_siblings() {
    let uuid = [
        0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
        0x00,
    ];
    let eui = [1u8, 2, 3, 4, 5, 6, 7, 8];
    let nguid = [9u8; 16];
    let list = descriptors(&[(0x01, &eui), (0x02, &nguid), (0x03, &uuid)]);
    assert_eq!(
        namespace_uuid(&list),
        Some(uuid),
        "the UUID descriptor is read past the EUI64 and NGUID descriptors"
    );
}

#[test]
fn namespace_uuid_rejects_a_namespace_identify_buffer() {
    // Identify Namespace (CNS 0) starts with NSZE and NCAP, and its write
    // protect bit at byte 99 does not name the namespace.
    let mut identify = [0u8; 4096];
    identify[..16].copy_from_slice(&[0x77; 16]);
    identify[99] = 1;
    assert_eq!(
        namespace_uuid(&identify),
        None,
        "a CNS 0 identify buffer must not be read as a descriptor list"
    );
}

#[test]
fn namespace_uuid_rejects_a_list_without_a_uuid_descriptor() {
    let eui = [1u8; 8];
    assert_eq!(
        namespace_uuid(&descriptors(&[(0x01, &eui)])),
        None,
        "an EUI64-only list names no namespace UUID"
    );
    assert_eq!(
        namespace_uuid(&[0u8; 4096]),
        None,
        "zero padding ends the descriptor list"
    );
}
