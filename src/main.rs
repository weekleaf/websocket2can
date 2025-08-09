use clap::{Parser, Subcommand};
use prost::Message;
use socketcan::{tokio::AsyncCanSocket, CanSocket, Socket, CanDataFrame, EmbeddedFrame, StandardId, Frame, CanFrame};
use log::{error, info, warn};
use tokio_util::sync::CancellationToken;
use tokio::{net::{TcpListener, TcpStream}, select, sync::mpsc::{Receiver, Sender, UnboundedReceiver, UnboundedSender}};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tokio::io::{AsyncRead, AsyncWrite};
use hyper::{body::{Bytes, Incoming}, Request, Response, StatusCode, upgrade::Upgraded};
use http_body_util::Full;
use hyper_util::rt::TokioIo;
use futures_util::{stream::{SplitSink, SplitStream},SinkExt, StreamExt,};
use tungstenite::{Message as WsMessage};
use std::time::Duration;

mod msg;

#[derive(Debug, Parser)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
    #[arg(help = "SocketCAN interface name (e.g. can0)")]
    bus: String,
}

#[derive(Debug, Subcommand)]
#[clap(disable_help_subcommand = true)]
enum Commands {
    #[command(about = "Listen on specified address and port for WebSocket connections")]
    Listen {
        #[arg(help = "Address to listen on (e.g. 0.0.0.0)")]
        address: String,
        #[arg(help = "Port to listen on (e.g. 8080)")]
        port: u16,
    },
    #[command(about = "Connect to specified WebSocket URL")]
    Connect {
        #[arg(help = "WebSocket URL to connect to (e.g. ws://localhost:8080)")]
        url: String,
        cmd: String,
    },
}

#[tokio::main]
async fn main() {
    env_logger::init_from_env(
        env_logger::Env::default().filter_or(env_logger::DEFAULT_FILTER_ENV, "info"),
    );
    let args = Cli::parse();
    {
        let socket_can = CanSocket::open(&args.bus);
        if let Err(e) = socket_can {
            error!("Failed to open CAN interface: {}", e);
            std::process::exit(255);
        }
    } 
    let cancel = CancellationToken::new();
    let cancel2 = cancel.clone();
    ctrlc::set_handler(move || {
        cancel2.cancel();
    })
    .unwrap();
    match args.command {
        Commands::Listen { address, port } => {
            select! {
                _ = cancel.cancelled() => {},
                _ = ws_listen(address, port, args.bus, cancel.clone()) => {}
            }
        }
        Commands::Connect { url, cmd } => {
            ws_connect(url, args.bus, cmd.clone(), cancel.clone()).await;
        }
    }
}

type HyperRespError = Box<dyn std::error::Error + Send + Sync + 'static>;

async fn ws_listen(address: String, port: u16, bus: String, cancel: CancellationToken) {
    let addr = format!("{}:{}", address, port);
    let listener = TcpListener::bind(&addr).await.unwrap_or_else(|_| {
        error!("Failed to bind to address: {}", &addr);
        std::process::exit(255);
    });
    info!("Listening on: {}", &addr);

    let http = hyper::server::conn::http1::Builder::new();
    loop {
        if let Ok((stream, _)) = listener.accept().await {
            stream.set_nodelay(true).unwrap();
            let peer = stream.peer_addr().unwrap();
            let connection = http
            .serve_connection(
                TokioIo::new(stream),
                hyper::service::service_fn(|mut request: Request<Incoming>| {
                    let bus = bus.clone();
                    let cancel = cancel.clone();
                    let peer = peer.clone();
                    async move {
                        if hyper_tungstenite::is_upgrade_request(&request) {
                            let (response, websocket) =
                                hyper_tungstenite::upgrade(&mut request, None)?;

                            tokio::spawn(async move {
                                let ws: hyper_tungstenite::WebSocketStream<TokioIo<Upgraded>> = websocket.await.unwrap();
                                handle_sever(ws, bus, cancel, peer.to_string()).await;
                            });

                            Result::<_, HyperRespError>::Ok(response)
                        } else {
                            let mut resp = Response::new(Full::<Bytes>::from("WebSocket only"));
                            *resp.status_mut() = StatusCode::BAD_REQUEST;
                            Ok(resp)
                        }
                    }
                })
            )
            .with_upgrades()
            .await;
        }
    }
}

async fn ws_connect(url: String, bus: String, cmd: String, cancel: CancellationToken) {
    info!("Connecting to: {}", url);
    let res = select! {
        c = tokio_tungstenite::connect_async(&url) => c,
        _ = cancel.cancelled() => return,
    };
    let ws_stream = match res {
        Ok((ws, _)) => ws,
        Err(e) => {
            error!("Error during websocket handshake: {}", e);
            return;
        }
    };
    info!("Connected to: {}", url);
    match ws_stream.get_ref() {
        MaybeTlsStream::Plain(stream) => {
            stream.set_nodelay(true).unwrap();
        }
        _ => warn!("set_nodelay not implemented for TLS streams"),
    }
    let _ = handle_client(ws_stream, bus.clone(), cmd, cancel.clone(), url.clone()).await;
}

async fn handle_client(
    ws: WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    bus_name: String,
    cmd: String,
    cancel: CancellationToken,
    peer: String,
) {
    let (mut ws_sink, mut ws_stream) = ws.split();
    tokio::select! {
        _ = cmd_motor(&mut ws_sink, cmd.clone()) => {},
        _ = print_motor(&mut ws_stream) => {},
        _ = cancel.cancelled() => {},
    }
    let _ = ws_sink.send(WsMessage::Close(None)).await;
}

async fn handle_sever(
    // ws: hyper_tungstenite::WebSocketStream<TokioIo<Upgraded>>,
    ws: WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>,
    bus_name: String,
    cancel: CancellationToken,
    peer: String,
) {
    let (mut ws_sink, mut ws_stream) = ws.split();
    if let Ok(socket_can) = socketcan::tokio::CanSocket::open(&bus_name) {
        let queue_len = 70;
        let (can_sink, can_stream) = socket_can.split();
        let (w2c_ch_tx, w2c_ch_rx) = tokio::sync::mpsc::channel::<msg::Cmd>(queue_len);
        let (c2w_ch_tx, c2w_ch_rx) = tokio::sync::mpsc::channel::<msg::Motor>(queue_len);

        let ws_rx_fut = ws_rx(&mut ws_stream, w2c_ch_tx);
        let ws_tx_fut = ws_tx(&mut ws_sink, c2w_ch_rx);
        let can_rx_fut = can_rx(c2w_ch_tx, can_stream);
        let can_tx_fut = can_tx(w2c_ch_rx, can_sink);

        tokio::select! {
            _ = ws_rx_fut => {},
            _ = ws_tx_fut => {},
            _ = can_rx_fut => {},
            _ = can_tx_fut => {},
            _ = cancel.cancelled() => {},
        }
        let _ = ws_sink.send(WsMessage::Close(None)).await;
    }
}

async fn ws_rx(
    ws_stream: &mut SplitStream<WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>>,
    w2c_ch_tx: Sender<msg::Cmd>
) {
    while let Some(msg) = ws_stream.next().await {
        use tungstenite::Message::*;
        if let Ok(msg) = msg {
            if let Binary(bin) = msg {
                if let Ok(cmd) = msg::Cmd::decode(&*bin) {
                    let _ = w2c_ch_tx.try_send(cmd);
                }
            }
        }
    }
}

async fn can_tx(
    mut w2c_ch_rx: Receiver<msg::Cmd>,
    mut can_sink: SplitSink<AsyncCanSocket<CanSocket>, CanFrame>
) {
    let enable_frame = socketcan::CanFrame::Data(
        CanDataFrame::new(
        StandardId::new(0x10).unwrap(), 
        &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFC]
        ).unwrap()
    );
    let _ = can_sink.send(enable_frame).await;
    while let Some(msg) = w2c_ch_rx.recv().await {
        if msg.cmd == "start" {
            let frame = CanFrame::new(
                StandardId::new(0x10).unwrap(),
                &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
                (1 >> 8) as u8,
                (1 & 0xFF) as u8
                ]
            ).unwrap();
            let _ = can_sink.send(frame).await;
        } else if msg.cmd == "stop" {
            let disable_frame = socketcan::CanFrame::Data(
                CanDataFrame::new(
                StandardId::new(0x10).unwrap(), 
                &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFD]
                ).unwrap()
            );
            let _ = can_sink.send(disable_frame).await;
        }
    }
}

async fn can_rx(
    c2w_ch_tx: Sender<msg::Motor>,
    mut can_stream: SplitStream<AsyncCanSocket<CanSocket>>,
) {
    while let Some(Ok(socketcan::CanFrame::Data(frame))) = can_stream.next().await {
        if frame.raw_id() == 0x01 {
            let mut motor_data = Motor::new();
            motor_data.handle_frame(&frame);
            let motor = msg::Motor {
                spd: motor_data.read_vel
            };
            let _ = c2w_ch_tx.try_send(motor);
        }
    }
}

async fn ws_tx(
    ws_sink: &mut SplitSink<WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>, WsMessage>,
    mut c2w_ch_rx: Receiver<msg::Motor>
) {
    while let Some(msg) = c2w_ch_rx.recv().await {
        let _ = ws_sink.send(WsMessage::Binary(msg.encode_to_vec().into())).await;
    }
}

async fn cmd_motor(
    ws_sink: &mut SplitSink<WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>, WsMessage>,
    cmd: String
) {
    loop {
        let cmd = msg::Cmd {
            cmd: cmd.clone(),
        };
        let _ = ws_sink.send(WsMessage::Binary(cmd.encode_to_vec().into())).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn print_motor(
    ws_stream: &mut SplitStream<WebSocketStream<impl AsyncRead + AsyncWrite + Unpin>>,
) {
    while let Some(msg) = ws_stream.next().await {
        use tungstenite::Message::*;
        if let Ok(msg) = msg {
            if let Binary(bin) = msg {
                if let Ok(motor) = msg::Motor::decode(&*bin) {
                    println!("spd : {}", motor.spd);
                }
            }
        }
    }
}

fn limit_min_max(x: &mut f32, min: f32, max: f32) {
    if *x <= min {
        *x = min;
    } else if *x > max {
        *x = max;
    }
}

fn float_2_uint(mut x: f32, x_min: f32, x_max: f32, bits: u8) -> u16 {
    limit_min_max(&mut x, x_min, x_max);
    let span = x_max - x_min;
    let data_norm = (x - x_min) / span;
    (data_norm * (((1 << bits) - 1) as f32)) as u16
}

fn uint_2_float(x: u16, x_min: f32, x_max: f32, bits: u8) -> f32 {
    let span =  x_max - x_min;
    let data_norm = x as f32 / (((1 << bits) - 1) as f32);
    data_norm * span + x_min
}

struct Motor {
    read_pos: f32,
    read_vel: f32,
    read_t: f32,
}

impl Motor {
    fn new() -> Self {
        Self {
            read_pos: 0f32,
            read_vel: 0f32,
            read_t: 0f32,
        }
    }

    fn handle_frame(&mut self, frame: &CanDataFrame) {
        let mut read_data  = frame.data();
        let read_pos_uint = ((read_data[1]) as u16) << 8 | (read_data[2] as u16);
        let read_vel_uint = ((read_data[3] as u16)) << 4 | ((read_data[4] as u16)) >> 4;
        let read_t_uint = ((read_data[4] & 0xF) as u16) << 8 | (read_data[5] as u16);

        self.read_pos = uint_2_float(read_pos_uint, -3.141593, 3.141593, 16);
        self.read_vel = uint_2_float(read_vel_uint, -50f32, 50f32, 12);
        self.read_t = uint_2_float(read_t_uint, -10f32, 10f32, 12);
    }
}