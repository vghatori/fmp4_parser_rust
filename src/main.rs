mod demuxer;

use demuxer::demuxer::{SegmentParser, ParsedSegment};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use anyhow::Result;
use bytes::Bytes;
use futures_util::StreamExt;
use tungstenite::client::IntoClientRequest;

#[tokio::main]
async fn main() -> Result<()> {
    let stream_id = "060f350f-9da8-422d-b14d-eb9642bea92a";
    let ws_url = format!(
        "wss://sfu-do-streaming.ermis.network/stream-gate/software/Ermis-streaming/{}",
        stream_id
    );

    let ws_request = ws_url.into_client_request()?;
    let (mut ws_stream, _) = connect_async(ws_request).await?;

    let mut demuxer = SegmentParser::new(false);
    let mut fragment_count = 0;

    println!("Connected to WebSocket stream...");

    while let Some(msg) = ws_stream.next().await {
        match msg? {
            Message::Text(text) => {
                println!("Received text message: {}", text);
            }

            Message::Binary(byte_data) => {
                fragment_count += 1;
                process_data(byte_data.slice(1..), &mut demuxer, &mut fragment_count);
            }

            Message::Close(_) => {
                println!("WebSocket closed");
                break;
            }

            _ => {}
        }
    }

    println!("\nTotal fragments received: {}", fragment_count);

    Ok(())
}

fn process_data(
    data: Bytes,
    demuxer: &mut SegmentParser,
    fragment_count: &mut i32,
) {

    let data = Bytes::from(data);

    println!("\n=== Fragment {} ({} bytes) ===", fragment_count, data.len());

    // Xử lý fragment
    match demuxer.parse_segment(data) {
        Ok(frames) => {
            // Option 1: Destructure the tuple
           // println!("frames : {:#?}", frames);
            let ParsedSegment {video_frames, audio_frames} = frames;
            if video_frames.is_empty() && audio_frames.is_empty() {
                // Handle empty case
            } else {
                println!("Decoded {} video frames and {} audio frames:",
                         video_frames.len(), audio_frames.len());

                for (i, frame) in video_frames.iter().enumerate() {
                    println!("Video frame {}: pts={:?}, key={}, dts={:?}, data count={}",
                             i, frame.timestamp, frame.is_keyframe, frame.duration, frame.data.len());
                }

                for (i, frame) in audio_frames.iter().enumerate() {
                    println!("Audio frame {}: pts={:?}, key={}, dts={:?}, data count={}",
                             i, frame.timestamp, frame.is_keyframe, frame.duration, frame.data.len());
                }
            }
        }
        Err(e) => {
            eprintln!("Error processing fragment: {}", e);
        }
    }
}