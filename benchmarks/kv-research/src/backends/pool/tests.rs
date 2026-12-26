use super::*;

#[tokio::test]
async fn a_connection_is_held_by_one_call_and_returns_when_the_call_ends() {
    let pool = Pool::new(vec![1, 2]);
    let first = pool.take().await;
    let second = pool.take().await;
    assert_ne!(*first, *second);
    // All are taken: the next call waits.
    let waits = tokio::time::timeout(std::time::Duration::from_millis(20), pool.take()).await;
    assert!(waits.is_err());
    let freed = *first;
    drop(first);
    assert_eq!(*pool.take().await, freed);
}
