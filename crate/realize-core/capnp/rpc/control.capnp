@0xe3dce7cd32acae48;

using Rust = import "/capnpc/rust.capnp";
using import "result.capnp".Result;

$Rust.parentModule("rpc::control");

# Control the local realize server.
interface Control {
  transfer @0 () -> (transfer: Transfer);
  
  listPeers @1 () -> (res:List(PeerConnectionInfo));
  # list peers and their connection status
  
  keepConnected @2 (peer: Text) -> ();
  # attempt to keep connected to the given peer
  
  disconnect @3 (peer: Text) -> ();
  # disconnect to the given peer or stop trying to connect

  createArena @4 (req: CreateArenaRequest) -> (res: Result(CreateArenaResponse, CreateArenaError));
  # create a new local arena

  removeArena @5 (req: RemoveArenaRequest) -> (res: Result(RemoveArenaResponse, RemoveArenaError));

  listAttr @6 (req: ListAttrRequest) -> (res: Result(ListAttrResponse, AttrError));
  getAttr @7 (req: GetAttrRequest) -> (res: Result(GetAttrResponse, AttrError));
  setAttr @8 (req: SetAttrRequest) -> (res: Result(SetAttrResponse, AttrError));

  emptyTrash @9 (arena: Text) -> ();
  emptyCache @10 (arena: Text) -> ();
}

struct PeerConnectionInfo {
  peer @0:Text;
  connected @1:Bool; # if true, peer is currently connected
  keepConnected @2:Bool; # if true, the server will keep trying to connect
}



interface Transfer {
  subscribe @0 (subscriber: Subscriber) -> ();
  start @1 () -> ();
  shutdown @2 () -> ();
  isRunning @3 () -> (running: Bool);
  allJobs @4 () -> (jobs: List(JobInfo)); # List pending, active and failed jobs.
  getJob @5 (arena: Text, pathid: UInt64) -> (job: JobInfo);
  resetJob @6 (arena: Text, path: Text) -> (found: Bool); # Reset a job so it is aborted and rescheduled.
  cancelJob @7 (arena: Text, path: Text) -> (found: Bool); # Cancel a job so it is aborted and not rescheduled.

  interface Subscriber {
    notify @0 (notification: TransferNotification) -> stream;

    reset @1 () -> stream;
    # Provide a list of all jobs as catchup and as a
    # way to reset the stream when the channel is full.
    #
    # Whenever sent, this should overwrite the state
    # built from previous notifications. Jobs not reported
    # should be considered finished, successfully or not.
  }
}

struct TransferNotification {
  arena @0: Text;
  jobId @1: UInt64;
  pathId @8: UInt64;

  union {
    pending @2: Void;
    idle @3: Void;
    start @4: Void;
    stop @5: Stop;
    updateByteCount @6: UpdateByteCount;
    updateAction @7: UpdateAction;
  }

  struct Stop {
    status @0: JobStatus;
  }

  struct UpdateByteCount {
    currentBytes @0: UInt64;
    totalBytes @1: UInt64;
  }

  struct UpdateAction {
    action @0: JobAction;
  }
}

struct Job {
  path @0: Text;
  hash @1: Data;
}

struct JobInfo {
  arena @0: Text;
  pathid @1: UInt64;
  id @2: UInt64;
  job @3: Job;
  state @4: TransferState;

  # Number of times the job failed.
  failureCount @5: UInt32;

  # Don't retry until that time.
  #
  # Time is seconds since the beginning of the Unix epoch, or 0 if not set.
  #
  # If 0 and failure_count > 0, the job won't be retried.
  backoff @6: UInt64;

  # Total size of the file in bytes. 0 if unknown.
  totalBytes @7: UInt64;

  # Number of bytes already available locally for this job's target version.
  availableBytes @8: UInt64;
}

enum TransferState {
  idle @0;
  pending @1;
  running @2;
}

struct JobStatus {
  union {
    done @0: Void;
    abandoned @1: Text;
    cancelled @2: Void;
    noPeers @3: Void;
    failed @4: Void;
  }
}

enum JobAction {
  download @0;
  verify @1;
  repair @2;
}

struct CreateArenaRequest {
  arena @0: Text; # name of the arena to create
  dir @1: Data; # path to the arena's local directory 
}

struct CreateArenaResponse {}

struct CreateArenaError {
  
  issue @0: SanityCheckIssue;
}

struct RemoveArenaRequest {
  arena @0: Text; # name of the arena to remove

}

struct RemoveArenaResponse {
  dir @0: Data; # path to the arena's local directory, may be missing
  workdir @1: Data; # path to the arena's local directory, may be missing
}

struct RemoveArenaError {
}

struct SanityCheckIssue {
  check @0: Check;
  path @1: Data;

  enum Check {
    exists @0;
    readableDir @1;
    writableDir @2;
    sameDevice @3;
  }
}

struct AttrError {
  union {
    noSuchAttribute @0: Void;
    invalidAttributeValue @1: Void;
    unknownArena @2: Void;
    pathNotFound @3: Void;
  }
}

struct ListAttrRequest {
  arena @0: Text;
  path @1: Text;
}

struct ListAttrResponse {
  attrs @0: List(Text);
}

struct GetAttrRequest {
  attr @0: Text;
  arena @1: Text;
  path @2: Text;
}
struct GetAttrResponse {
  value @0: Text;
}

struct SetAttrRequest {
  attr @0: Text;
  value @1: Text;
  arena @2: Text;
  path @3: Text;
}
struct SetAttrResponse {
}                            
