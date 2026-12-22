use super::*;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use std::net::{Ipv4Addr, SocketAddrV4};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

const PAIR: &[u8] = b"nice-sync/request/1";

// TCP advertises only the temporary public endpoint ID. Pin it before sending
// the invitation via Iroh. The independent random suffix authorizes the sender.
pub struct Receiver {
    socket: TcpListener,
    endpoint: iroh::Endpoint,
    pin: [u8; 8],
    address: SocketAddrV4,
}
impl Receiver {
    pub async fn open(ip: Ipv4Addr) -> Result<Self> {
        ensure!(
            !ip.is_unspecified() && !ip.is_multicast(),
            "Укажите локальный IPv4"
        );
        let socket = TcpListener::bind((ip, 0)).await?;
        let address = SocketAddrV4::new(ip, socket.local_addr()?.port());
        let endpoint =
            wire::bind_protocol(SecretKey::generate(), Some(address.into()), PAIR).await?;
        let mut pin = [0; 8];
        pin.copy_from_slice(&SecretKey::generate().to_bytes()[..8]);
        Ok(Self {
            socket,
            endpoint,
            address,
            pin,
        })
    }
    pub fn code(&self) -> String {
        let mut data = self.address.ip().octets().to_vec();
        data.extend(self.address.port().to_be_bytes());
        data.extend(&blake3::hash(self.endpoint.id().as_bytes()).as_bytes()[..12]);
        data.extend(self.pin);
        URL_SAFE_NO_PAD.encode(data)
    }
    pub async fn receive(self, state: &Path) -> Result<String> {
        loop {
            tokio::select! {
                stream=self.socket.accept()=>{
                    let (mut client,_)=stream?;
                    let _=client.write_all(self.endpoint.id().as_bytes()).await;
                }
                incoming=self.endpoint.accept()=>{
                    let incoming=incoming.context("Приём остановлен")?;
                    let request=tokio::time::timeout(Duration::from_secs(5), async{
                        let conn=incoming.await?;
                        let (send,mut recv)=conn.accept_bi().await?;
                        let ((pin,code),_)=wire::read_request::<([u8;8],String)>(&mut recv).await?;
                        ensure!(pin==self.pin,"Недействительный код");
                        Ok::<_,anyhow::Error>((code,conn,send))
                    }).await;
                    if let Ok(Ok((code,conn,mut send)))=request{
                        let joined=enrollment::join(state,&code,None).await;
                        let receipt=joined.as_ref().map(|_|((),Vec::new())).map_err(|e|anyhow::anyhow!("{e:#}"));
                        let _=wire::reply(&mut send,receipt).await;
                        let _=tokio::time::timeout(Duration::from_secs(1),conn.closed()).await;
                        self.endpoint.close().await;
                        return joined
                    }
                }
            }
        }
    }
}

pub async fn pair_send(state: &Path, name: String, code: &str) -> Result<()> {
    let data = URL_SAFE_NO_PAD
        .decode(code.trim())
        .context("Неверный код")?;
    ensure!(data.len() == 26, "Неверная длина кода");
    let ip = Ipv4Addr::new(data[0], data[1], data[2], data[3]);
    let addr = SocketAddr::from((ip, u16::from_be_bytes([data[4], data[5]])));
    let pin: [u8; 8] = data[18..].try_into()?;
    tokio::time::timeout(Duration::from_secs(40), async {
        let mut stream = TcpStream::connect(addr).await?;
        let mut key = [0; 32];
        stream.read_exact(&mut key).await?;
        ensure!(
            blake3::hash(&key).as_bytes()[..12] == data[6..18],
            "Не совпадает ключ устройства"
        );
        let endpoint =
            wire::bind_protocol(SecretKey::generate(), Some("0.0.0.0:0".parse()?), PAIR).await?;
        let target = EndpointAddr::new(EndpointId::from_bytes(&key)?).with_ip_addr(addr);
        let conn = endpoint.connect(target, PAIR).await?;
        let invitation = invite(state, name)?;
        let _: ((), _) = wire::call(&conn, &(pin, invitation), &[]).await?;
        conn.close(0u32.into(), b"sent");
        endpoint.close().await;
        Ok(())
    })
    .await
    .context("Нет подтверждения за 40 секунд. Проверьте список устройств")?
}
