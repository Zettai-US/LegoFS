#![no_main]
use badfs_fuzz::*;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: [ClientOperations; 1023]| {
    test_client(&data);
});
