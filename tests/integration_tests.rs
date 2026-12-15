//! Integration tests module

mod common;

mod integration {
    mod concurrent_install_tests;
    mod dependency_cycle_tests;
    mod e2e_install_resolve_search_tests;
    mod frozen_lockfile_tests;
    mod package_dir_tests;
    mod package_flow_tests;
}
