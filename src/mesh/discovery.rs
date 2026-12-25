use futures_util::StreamExt;
use iroh::{Endpoint, EndpointAddr};
use std::time::Duration;

// A selected path can suppress Iroh's implicit lookup. Ask all configured
// resolvers again, keeping any usable answers even if another stalls.
pub(super) async fn refresh(endpoint: &Endpoint, address: &mut EndpointAddr) {
    let peer = address.id;
    let services = match endpoint.address_lookup() {
        Ok(services) => services,
        Err(error) => {
            eprintln!("Mesh {peer}: lookup unavailable: {error}");
            return;
        }
    };
    let mut found = false;
    let lookup = async {
        let results = services.resolve(peer);
        tokio::pin!(results);
        while let Some(result) = results.next().await {
            match result {
                Ok(Ok(item)) if item.endpoint_id() == peer => {
                    let fresh = item.into_endpoint_addr();
                    found |= !fresh.addrs.is_empty();
                    address.addrs.extend(fresh.addrs);
                }
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => eprintln!("Mesh {peer}: resolver: {error}"),
                Err(error) => eprintln!("Mesh {peer}: lookup failed: {error}"),
            }
        }
    };
    if tokio::time::timeout(Duration::from_secs(5), lookup)
        .await
        .is_err()
    {
        eprintln!("Mesh {peer}: lookup timed out (5s)");
    }
    if found {
        eprintln!("Mesh {peer}: retry with resolved addresses");
    } else {
        eprintln!("Mesh {peer}: no fresh addresses, retry with existing routes");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iroh::{SecretKey, address_lookup::memory::MemoryLookup, endpoint::presets};

    #[tokio::test]
    async fn retry_picks_up_changed_route_and_preserves_fallback() -> anyhow::Result<()> {
        let lookup = MemoryLookup::new();
        let endpoint = Endpoint::builder(presets::Minimal)
            .address_lookup(lookup.clone())
            .bind()
            .await?;
        let peer = SecretKey::generate().public();
        let fallback = EndpointAddr::new(peer).with_ip_addr("127.0.0.1:1111".parse()?);
        let mut target = fallback.clone();
        refresh(&endpoint, &mut target).await;
        assert_eq!(target, fallback);
        for port in [2222, 3333] {
            let socket = format!("127.0.0.1:{port}").parse()?;
            lookup.set_endpoint_info(EndpointAddr::new(peer).with_ip_addr(socket));
            target = fallback.clone();
            refresh(&endpoint, &mut target).await;
            assert_eq!(target, fallback.clone().with_ip_addr(socket));
        }
        endpoint.close().await;
        Ok(())
    }
}
