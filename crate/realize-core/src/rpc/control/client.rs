use super::control_capnp;
use realize_network::unixsocket;

/// Connect to a running daemon through the given socket path.
///
/// Panics if run outside of a [LocalSet].
pub async fn connect(
    socket_path: &std::path::Path,
) -> anyhow::Result<control_capnp::control::Client> {
    unixsocket::connect(socket_path).await
}

/// Get a Transfer client from a Control client
pub async fn get_transfer(
    c: &control_capnp::control::Client,
) -> Result<control_capnp::transfer::Client, capnp::Error> {
    c.transfer_request()
        .send()
        .promise
        .await?
        .get()?
        .get_transfer()
}
