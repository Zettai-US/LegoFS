use std::fs::OpenOptions;
use std::sync::Arc;

use legofs_common::fabric_mapping::{FabricMapAccess, FabricRegionMapping};
use legofs_common::serving_transport::durable_journal::{
    CxlDurableJournal, DurableJournalError, DurableJournalReader,
};
use legofs_common::serving_transport::internal::DurableStreamRef;
use legofs_common::serving_transport::layout::{ServingRegionLayout, DEFAULT_LANE_DEPTH};

struct Fixture {
    path: std::path::PathBuf,
    layout: ServingRegionLayout,
    mapping: Arc<FabricRegionMapping>,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "legofs-durable-journal-{name}-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        let layout =
            ServingRegionLayout::new(0, 256 * 1024 * 1024, 2, DEFAULT_LANE_DEPTH, 4096).unwrap();
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        file.set_len(layout.region_length).unwrap();
        drop(file);
        let mapping = Arc::new(
            FabricRegionMapping::open(
                &path,
                layout.region_offset,
                layout.region_length,
                FabricMapAccess::ReadWrite,
            )
            .unwrap(),
        );
        Self {
            path,
            layout,
            mapping,
        }
    }

    fn writer(&self) -> CxlDurableJournal {
        CxlDurableJournal::open(
            Arc::clone(&self.mapping),
            self.layout.txn_journal_offset,
            self.layout.txn_journal_length,
            2,
            3,
            5,
        )
        .unwrap()
    }

    fn reader(&self) -> DurableJournalReader {
        DurableJournalReader::new(
            Arc::clone(&self.mapping),
            self.layout.txn_journal_offset,
            self.layout.txn_journal_length,
            2,
            3,
            5,
        )
        .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

#[test]
fn append_reopen_and_direct_peer_prefix_validation() {
    let fixture = Fixture::new("reopen");
    let journal = fixture.writer();
    assert_eq!(journal.append(0, b"prepare").unwrap().durable_seq, 1);
    assert_eq!(journal.append(1, b"commit").unwrap().durable_seq, 2);

    let reader = fixture.reader();
    let durable = DurableStreamRef {
        authority: 2,
        format_generation: 3,
        log_stream_generation: 5,
        durable_seq: 2,
    };
    let evidence = reader.validate_durable_ref(durable).unwrap();
    assert_eq!(evidence.durable_seq, 2);
    assert_eq!(
        reader.read_records().unwrap(),
        vec![b"prepare".to_vec(), b"commit".to_vec()]
    );

    drop(journal);
    let reopened = fixture.writer();
    assert_eq!(reopened.durable_prefix().unwrap(), 2);
    assert_eq!(reopened.read_records().unwrap().len(), 2);
}

#[test]
fn stale_stream_and_receipt_past_prefix_fail_closed() {
    let fixture = Fixture::new("stale");
    let journal = fixture.writer();
    journal.append(0, b"prepare").unwrap();
    assert_eq!(
        fixture.reader().validate_durable_ref(DurableStreamRef {
            authority: 2,
            format_generation: 3,
            log_stream_generation: 5,
            durable_seq: 2,
        }),
        Err(DurableJournalError::DependencyOpen)
    );
    assert!(matches!(
        DurableJournalReader::new(
            Arc::clone(&fixture.mapping),
            fixture.layout.txn_journal_offset,
            fixture.layout.txn_journal_length,
            2,
            3,
            6,
        ),
        Err(DurableJournalError::GenerationMismatch)
    ));
}

#[test]
fn a_valid_anchor_that_promises_a_corrupt_record_is_not_rolled_back() {
    let fixture = Fixture::new("record-corrupt");
    let journal = fixture.writer();
    journal.append(0, b"prepare").unwrap();
    journal.append(1, b"commit").unwrap();
    fixture
        .mapping
        .zero(journal.record_offset(1).unwrap(), 4096)
        .unwrap();
    fixture
        .mapping
        .persist_absolute_ranges(&[(journal.record_offset(1).unwrap(), 4096)])
        .unwrap();
    assert!(matches!(
        fixture.reader().read_records(),
        Err(DurableJournalError::Corrupt)
    ));
}

#[test]
fn torn_newest_anchor_leaves_only_the_previous_continuous_prefix() {
    let fixture = Fixture::new("anchor-torn");
    let journal = fixture.writer();
    journal.append(0, b"prepare").unwrap();
    let newest = journal.append(1, b"commit").unwrap();
    fixture
        .mapping
        .zero(
            journal.anchor_offset(newest.anchor_generation).unwrap(),
            4096,
        )
        .unwrap();
    fixture
        .mapping
        .persist_absolute_ranges(&[(
            journal.anchor_offset(newest.anchor_generation).unwrap(),
            4096,
        )])
        .unwrap();
    let reader = fixture.reader();
    assert_eq!(reader.read_prefix().unwrap().durable_seq, 1);
    assert_eq!(reader.read_records().unwrap(), vec![b"prepare".to_vec()]);
}
