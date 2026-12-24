@0xca95085c49f2ff10;

using Rust = import "/capnpc/rust.capnp";
$Rust.parentModule("arena::types");

# Store retry information about a job.
struct FailedJobTableEntry {
  # Number of times the job failed.
  failureCount @1: UInt32;

  retry: union {
    # Don't retry until that time.
    #
    # Time is seconds since the beginning of the Unix epoch.
    after @0: UInt64;

    whenPeerConnects @2: Void;
  }
}

# An extended representation of Job that includes internal storage jobs.
struct StorageJob {
  union {
    download @0: Download;
    unrealize @1: Unrealize;
    realize @2: Realize;
    protectBlob @3: UInt64;
    unprotectBlob @4: UInt64;
  }

  struct Download {
    path @0: Text;
    hash @1: Data;
  }

  struct Unrealize {
    pathid @0: UInt64;
    indexedHash @1: Data;
  }

  struct Realize {
    pathid @0: UInt64;
    hash @1: Data;
  }
}

# An entry in the job table.
struct JobTableEntry {
  # Dirty index of the last update.
  dirtyIndex @0: UInt64;

  # The job to execute.
  job @1: StorageJob;

  # Number of times the job failed.
  failureCount @2: UInt32;

  retry: union {
    # Ready to run immediately.
    none @3: Void;

    # Don't retry until that time.
    #
    # Time is seconds since the beginning of the Unix epoch.
    after @4: UInt64;

    whenPeerConnects @5: Void;
  }
}
