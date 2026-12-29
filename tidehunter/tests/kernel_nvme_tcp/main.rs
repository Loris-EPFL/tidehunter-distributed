//! Storage nodes and coordinators as separate processes over kernel NVMe/TCP on
//! one host. Needs root, `nvmet-tcp`, `nvme-tcp` and a mounted configfs. The
//! tests share the target ports of the host, so run them one at a time:
//! `--ignored --test-threads=1`.

#![cfg(target_os = "linux")]

mod cluster;
mod controllers;
mod coordinator;

use cluster::{
    Coordinator, Node, assert_no_subsystem_is_published, database_config, scratch_directory,
};

/// The subprocess entry point of [`Coordinator`].
#[test]
#[ignore = "subprocess entry point"]
fn coordinator_process() {
    coordinator::serve_commands();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn a_killed_coordinator_reopens_with_every_flushed_write() {
    let directory = scratch_directory();
    let mut node = Node::start(directory.path(), "node", 0);
    let database = database_config(directory.path(), 1, &[&node]);

    let mut writer = Coordinator::open(&database);
    writer.run("put 0 1500");
    writer.run("flush");
    writer.run("put 1500 1600");
    // Its controllers stay connected, and its last writes were not flushed.
    writer.kill();

    let mut reopened = Coordinator::open(&database);
    reopened.run("check 0 1500");
    reopened.run("put 1600 1700");
    reopened.run("check 1600 1700");
    reopened.close();
    node.stop();
    assert_no_subsystem_is_published();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn a_coordinator_reopens_after_it_and_its_owner_were_killed() {
    let directory = scratch_directory();
    let mut node = Node::start(directory.path(), "node", 0);
    let database = database_config(directory.path(), 1, &[&node]);

    let mut writer = Coordinator::open(&database);
    writer.run("put 0 1500");
    writer.run("flush");
    writer.kill();
    // The exports of the killed node stay published; its successor owns them.
    node.kill();
    node.restart();

    let mut reopened = Coordinator::open(&database);
    reopened.run("check 0 1500");
    reopened.run("put 1500 1600");
    reopened.run("check 1500 1600");
    reopened.close();
    node.stop();
    assert_no_subsystem_is_published();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn a_lost_read_controller_is_reconnected_and_a_lost_write_controller_stops_writes() {
    let directory = scratch_directory();
    let mut node = Node::start(directory.path(), "node", 0);
    let database = database_config(directory.path(), 1, &[&node]);
    let mut writer = Coordinator::open(&database);
    writer.run("put 0 300");
    writer.run("flush");
    writer.close();

    // Reads and writes of an owner share a controller once a write queue is
    // open, so the read loss comes before the first write of this process.
    let mut database_process = Coordinator::open(&database);
    database_process.run("check 0 300");
    controllers::delete(&database_process.run("stats"), controllers::Role::Read);
    database_process.run("check 0 300");
    assert!(
        controllers::read_resumes(&database_process.run("stats")) >= 1,
        "the reads went on without a new controller"
    );

    database_process.run("put 300 400");
    database_process.run("flush");
    controllers::delete(&database_process.run("stats"), controllers::Role::Write);
    database_process
        .command("put 400 500")
        .expect_err("a write after the loss of its controller");
    let cause = database_process
        .command("put 500 501")
        .expect_err("the database stays stopped");
    assert!(cause.contains("reopen required"), "{cause}");
    database_process.kill();

    let mut reopened = Coordinator::open(&database);
    reopened.run("check 0 400");
    reopened.run("put 400 500");
    reopened.run("check 400 500");
    reopened.close();
    node.stop();
    assert_no_subsystem_is_published();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn three_databases_share_two_owners_across_restarts() {
    let directory = scratch_directory();
    let mut nodes = [
        Node::start(directory.path(), "node-0", 0),
        Node::start(directory.path(), "node-1", 1),
    ];
    let databases: Vec<_> = (1..=3)
        .map(|database| database_config(directory.path(), database, &[&nodes[0], &nodes[1]]))
        .collect();

    let mut open: Vec<_> = databases
        .iter()
        .map(|path| Coordinator::open(path))
        .collect();
    for database in &mut open {
        database.run("put 0 200");
        database.run("flush");
        database.run("check 0 200");
    }
    for database in open {
        database.close();
    }
    for node in &mut nodes {
        node.stop();
    }
    assert_no_subsystem_is_published();
    for node in &mut nodes {
        node.restart();
    }
    for path in &databases {
        let mut reopened = Coordinator::open(path);
        reopened.run("check 0 200");
        reopened.close();
    }
    for node in &mut nodes {
        node.stop();
    }
    assert_no_subsystem_is_published();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn a_database_on_four_owners_survives_a_reopen() {
    let directory = scratch_directory();
    let mut nodes: Vec<_> = (0..4)
        .map(|slot| Node::start(directory.path(), &format!("node-{slot}"), slot))
        .collect();
    let database = database_config(directory.path(), 1, &nodes.iter().collect::<Vec<_>>());

    let mut writer = Coordinator::open(&database);
    writer.run("put 0 1000");
    writer.run("flush");
    writer.run("check 0 1000");
    writer.close();
    let mut reopened = Coordinator::open(&database);
    reopened.run("check 0 1000");
    reopened.close();
    for node in &mut nodes {
        node.stop();
    }
    assert_no_subsystem_is_published();
}

#[test]
#[ignore = "needs root and nvmet-tcp"]
fn owners_on_one_host_cannot_share_a_target_pool() {
    let directory = scratch_directory();
    let mut first_node = Node::start(directory.path(), "node-0", 0);
    let mut second_node = Node::start(directory.path(), "node-1", 0);
    let first = database_config(directory.path(), 1, &[&first_node]);
    let second = database_config(directory.path(), 2, &[&second_node]);

    let mut holder = Coordinator::open(&first);
    let (refused, opened) = Coordinator::start(&second);
    let cause = opened.expect_err("a second owner on the same target ports");
    assert!(
        cause.contains("refusing to share configfs object"),
        "{cause}"
    );
    drop(refused);
    holder.run("put 0 100");
    holder.run("check 0 100");
    holder.close();
    second_node.stop();
    first_node.stop();
    assert_no_subsystem_is_published();
}
