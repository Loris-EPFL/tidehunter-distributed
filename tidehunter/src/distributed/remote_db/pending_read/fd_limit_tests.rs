use super::fd_limit_warning;

#[test]
fn a_short_open_file_limit_is_reported() {
    let limits = "Limit                     Soft Limit           Hard Limit           Units     \n\
                  Max open files            1024                 524288               files     \n";
    assert_eq!(fd_limit_warning(limits, 512, 2), None);
    let warning = fd_limit_warning(limits, 513, 2).unwrap();
    assert!(
        warning.contains("limit 1024 is below the 1025"),
        "{warning}"
    );
    assert_eq!(
        fd_limit_warning("Max open files unlimited", 1 << 40, 1),
        None
    );
}
