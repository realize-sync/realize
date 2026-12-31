use crate::consensus::transfer::Transfer;
use crate::rpc::PeerStatus;

use super::Household;
use assert_fs::TempDir;
use assert_fs::prelude::*;
use realize_network::Server;
use realize_network::hostport::HostPort;
use realize_network::testing::TestingPeers;
use realize_storage::Blob;
use realize_storage::JobProcessorGuard;
use realize_storage::Storage;
use realize_storage::Version;
use realize_storage::utils::hash;
use realize_storage::{self, Filesystem};
use realize_types::Path;
use realize_types::{Arena, Hash, Peer};
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::task::LocalSet;
use tokio::time::timeout;

/// Create up to 3 inter-connected [Household]s for testing, with one
/// arena.
///
/// The peers are [TestingHouseholds::a] [TestingHouseholds::b] and
/// [TestingHouseholds::c]. The arena is
/// [TestingHouseholds::test_arena].
pub struct HouseholdFixture {
    pub peers: TestingPeers,
    peer_storage: HashMap<Peer, Arc<Storage>>,
    tempdir: TempDir,
    servers: HashMap<Peer, Arc<Server>>,
    guards: RefCell<Vec<JobProcessorGuard>>,
    households: RefCell<HashMap<Peer, Arc<Household>>>,
    transfers: RefCell<HashMap<Peer, Arc<Transfer>>>,
}

impl HouseholdFixture {
    pub fn a() -> Peer {
        TestingPeers::a()
    }
    pub fn b() -> Peer {
        TestingPeers::b()
    }
    pub fn c() -> Peer {
        TestingPeers::c()
    }
    pub fn test_arena() -> Arena {
        Arena::from("myarena")
    }

    /// Setup the fixture.
    pub async fn setup() -> anyhow::Result<Self> {
        let _ = env_logger::try_init();

        let tempdir = TempDir::new()?;
        let mut peer_storage = HashMap::new();
        for peer in [
            HouseholdFixture::a(),
            HouseholdFixture::b(),
            HouseholdFixture::c(),
        ] {
            let peer_dir = tempdir.child(peer.as_str());
            let storage = realize_storage::testing::storage(
                peer_dir.path(),
                [HouseholdFixture::test_arena()],
            )
            .await?;
            peer_storage.insert(peer, storage);
        }
        Ok(HouseholdFixture {
            peers: TestingPeers::new()?,
            peer_storage,
            tempdir,
            servers: HashMap::new(),
            guards: RefCell::new(vec![]),
            households: RefCell::new(HashMap::new()),
            transfers: RefCell::new(HashMap::new()),
        })
    }

    pub fn server(&self, peer: Peer) -> Option<&Arc<Server>> {
        self.servers.get(&peer)
    }

    /// Path where files for the test arena of the given peer are stored.
    pub fn arena_root(&self, peer: Peer) -> PathBuf {
        realize_storage::testing::arena_root(
            self.tempdir.child(peer.as_str()).path(),
            HouseholdFixture::test_arena(),
        )
    }

    /// Get a peer storage.
    pub fn storage(&self, peer: Peer) -> anyhow::Result<&Arc<Storage>> {
        self.peer_storage
            .get(&peer)
            .ok_or(anyhow::anyhow!("Unknown peer {peer}"))
    }

    /// Get a peer cache.
    pub fn cache(&self, peer: Peer) -> anyhow::Result<&Arc<Filesystem>> {
        Ok(self.storage(peer)?.cache())
    }

    /// Create a household for the given peer.
    ///
    /// This just spawns the Household on the LocalSet. The LocalSet
    /// must be run for the household to do something.
    ///
    /// This is a lower-level call that's usually not called directly. Prefer calling with_two_peers or with_three_peers
    pub fn household(&self, local: &LocalSet, peer: Peer) -> anyhow::Result<Arc<Household>> {
        let mut households = self.households.borrow_mut();
        if let Some(household) = households.get(&peer) {
            return Ok(Arc::clone(household));
        }

        let storage = self
            .peer_storage
            .get(&peer)
            .ok_or_else(|| anyhow::anyhow!("unknown peer: {peer}"))?;

        let household = Household::spawn(local, self.peers.networking(peer)?, storage.clone())?;
        households.insert(peer, Arc::clone(&household));

        let transfer = Transfer::new(&household, storage, true, 2);
        let guard = storage.set_job_processor(&transfer)?;
        self.guards.borrow_mut().push(guard);

        self.transfers
            .borrow_mut()
            .insert(peer, Arc::clone(&transfer));

        Ok(household)
    }

    /// Return the transfer created for the houshold of `peer`.
    ///
    /// The household must have been created for this to work.
    pub(crate) fn transfer(&self, peer: Peer) -> anyhow::Result<Arc<Transfer>> {
        self.transfers
            .borrow()
            .get(&peer)
            .map(|t| Arc::clone(t))
            .ok_or_else(|| {
                anyhow::anyhow!("no transfer for {peer}. Did you call create_household({peer})?")
            })
    }

    /// Run a test with two peers, [HouseholdFixture::a] and
    /// [HouseholdFixture::b] running and inter-connected.
    pub async fn with_two_peers(&mut self) -> anyhow::Result<WithTwoPeers> {
        let a = HouseholdFixture::a();
        let b = HouseholdFixture::b();
        let addr_a = self.pick_port(a)?;
        let addr_b = self.pick_port(b)?;
        assert!(addr_a != addr_b);

        let local = LocalSet::new();

        let household_a = self.household(&local, a)?;
        let mut server_a = Server::new(self.peers.networking(a)?);
        household_a.register(&mut server_a);
        let server_a = Arc::new(server_a);
        self.servers.insert(a, Arc::clone(&server_a));

        let household_b = self.household(&local, b)?;
        let mut server_b = Server::new(self.peers.networking(b)?);
        household_b.register(&mut server_b);
        let server_b = Arc::new(server_b);
        self.servers.insert(b, Arc::clone(&server_b));

        Ok(WithTwoPeers {
            local,
            addr_a,
            household_a,
            server_a,
            addr_b,
            household_b,
            server_b,
            connected: false,
        })
    }
    /// Wait for the given file to appear in the given peer's cache, in the test arena.
    ///
    /// This function waits for a specific version of the file (identified by hash) to avoid
    /// flaky tests that see intermediate states on Linux.
    pub async fn wait_for_file_in_cache(
        &self,
        peer: Peer,
        filename: &str,
        hash: &Hash,
    ) -> anyhow::Result<()> {
        let cache = self.cache(peer)?;
        let arena = HouseholdFixture::test_arena();
        let path = Path::parse(filename)?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let delay = Duration::from_millis(50);
        while cache.file_metadata((arena, &path)).await.is_err() && Instant::now() < deadline {
            tokio::time::sleep(delay).await;
        }
        while !cache
            .file_metadata((arena, &path))
            .await?
            .version
            .indexed_hash()
            .is_some_and(|h| *h == *hash)
            && Instant::now() < deadline
        {
            tokio::time::sleep(delay).await;
        }
        assert_eq!(
            Version::Indexed(hash.clone()),
            cache.file_metadata((arena, &path)).await?.version,
            "[arena]/{filename} {hash} never appeared the cache of {peer}"
        );

        Ok(())
    }

    pub async fn write_file(
        &self,
        peer: Peer,
        path_str: &str,
        content: &str,
    ) -> anyhow::Result<(Path, Hash)> {
        let root = self.arena_root(peer);
        let path = Path::parse(path_str)?;
        let realpath = path.within(&root);
        if let Some(parent) = realpath.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::write(realpath, content).await?;

        Ok((path, hash::digest(content)))
    }

    /// Write file to peer `write_peer` and wait for it to appear in the cache of `cached_peer`
    pub async fn write_file_and_wait(
        &self,
        write_peer: Peer,
        cache_peer: Peer,
        path_str: &str,
        content: &str,
    ) -> anyhow::Result<(Path, Hash)> {
        let (parsed_path, hash) = self.write_file(write_peer, path_str, content).await?;
        self.wait_for_file_in_cache(cache_peer, path_str, &hash)
            .await?;

        Ok((parsed_path, hash))
    }

    pub async fn open_file(&self, peer: Peer, path_str: &str) -> anyhow::Result<Blob> {
        let cache = self.cache(peer)?;
        Ok(cache
            .file_content((HouseholdFixture::test_arena(), &Path::parse(path_str)?))
            .await?
            .blob()
            .ok_or_else(|| anyhow::anyhow!("expected {path_str} on {peer} to be a remote file"))?)
    }

    // Pick a port for the given peer and store it in the network
    // configuration. Call this before calling houshold() to allow
    // households to communicate.
    ///
    /// This is a lower-level call that's usually not called directly. Prefer calling with_two_peers or with_three_peers
    pub fn pick_port(&mut self, peer: Peer) -> anyhow::Result<HostPort> {
        self.peers.pick_port(peer)
    }
}

/// Connect from `household` to `peer`.
///
/// Assumes that the household is not already connected to the peer.
pub async fn connect(household: &Arc<Household>, peer: Peer) -> anyhow::Result<()> {
    let mut status = household.peer_status();
    household.keep_peer_connected(peer)?;

    let delay = Duration::from_secs(3);
    assert_eq!(
        PeerStatus::Connected(peer),
        timeout(delay, status.recv())
            .await
            .map_err(|_| anyhow::anyhow!("timed out waiting to connect to {peer}"))??
    );

    Ok(())
}

/// Disconnects from `household` to `peer`.
///
/// Assumes that the household is connected to the peer.
pub async fn disconnect(household: &Arc<Household>, peer: Peer) -> anyhow::Result<()> {
    let mut status = household.peer_status();
    household.disconnect_peer(peer)?;

    let delay = Duration::from_secs(3);
    assert_eq!(
        PeerStatus::Disconnected(peer),
        timeout(delay, status.recv())
            .await
            .map_err(|_| anyhow::anyhow!("timed out waiting to disconnect from {peer}"))??
    );

    Ok(())
}

pub struct WithTwoPeers {
    local: LocalSet,
    household_a: Arc<Household>,
    addr_a: HostPort,
    server_a: Arc<Server>,
    addr_b: HostPort,
    household_b: Arc<Household>,
    server_b: Arc<Server>,
    connected: bool,
}

impl WithTwoPeers {
    pub fn interconnected(mut self) -> Self {
        self.connected = true;

        self
    }

    pub async fn run(
        self,
        test: impl AsyncFnOnce(Arc<Household>, Arc<Household>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let Self {
            local,
            household_a,
            addr_a,
            server_a,
            household_b,
            addr_b,
            server_b,
            connected,
        } = self;
        local
            .run_until(async move {
                let a = HouseholdFixture::a();
                let b = HouseholdFixture::b();

                server_a.listen(&addr_a).await?;
                server_b.listen(&addr_b).await?;

                if connected {
                    connect(&household_a, b).await?;
                    connect(&household_b, a).await?;
                }

                test(household_a, household_b).await
            })
            .await?;

        Ok(())
    }
}
