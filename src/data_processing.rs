//! Utilities for converting UDP bytes to flatbuffers-encoded messages.

use crate::config::EventUdpToKafkaConfig;
use crate::metrics::{
    INCOMING_UDP_HEADERS, INCOMING_UDP_INVALID_HEADER_DECLARED_LENGTH_TOO_LONG,
    INCOMING_UDP_INVALID_HEADER_DECLARED_LENGTH_TOO_SHORT, INCOMING_UDP_PACKET_SIZE,
    INCOMING_UDP_PACKET_SIZE_BY_IP, INCOMING_UDP_PACKET_TOO_SHORT, INCOMING_UDP_PACKETS,
    INCOMING_UDP_PACKETS_BY_IP, LARGE_CLOCK_DRIFT_MESSAGES, NEUTRON_EVENTS, PROCESSING_ERRORS,
    PROCESSING_ERRORS_BY_IP, STREAMING_CONTROL_BOARD_FRAMES, SYSTEM_GPS_CLOCK_DRIFT,
};
use crate::packet_formats::parse_board_data;
use crate::udp_message::{InvalidMessageReason, UdpMessageView};
use anyhow::Context;
use flatbuffers::FlatBufferBuilder;
use isis_streaming_data_types::flatbuffers_generated::events_ev44::{
    Event44Message, Event44MessageArgs, finish_event_44_message_buffer,
};
use isis_streaming_data_types::flatbuffers_generated::pulse_metadata_pu00::{
    Pu00Message, Pu00MessageArgs, finish_pu_00_message_buffer,
};
use log::{debug, warn};
use metrics::{counter, gauge};
use std::net::IpAddr;
use std::time::SystemTime;

/// Process a byte-slice of UDP data to the corresponding flatbuffers messages.
///
/// Input: binary data from a UDP packet, which may contain multiple event packets
pub fn process_udp_bytes_to_kafka<F>(
    fbb: &mut FlatBufferBuilder,
    udp_packet: &[u8],
    src_ip: &IpAddr,
    config: &EventUdpToKafkaConfig,
    mut sink: F,
) where
    F: FnMut(&[u8]),
{
    counter!(INCOMING_UDP_PACKETS).increment(1);
    counter!(INCOMING_UDP_PACKET_SIZE).increment(udp_packet.len() as u64);
    counter!(INCOMING_UDP_PACKETS_BY_IP, "ip" => src_ip.to_string()).increment(1);
    counter!(INCOMING_UDP_PACKET_SIZE_BY_IP, "ip" => src_ip.to_string())
        .increment(udp_packet.len() as u64);

    let frames = packet_to_frames(udp_packet);

    for frame in frames {
        counter!(INCOMING_UDP_HEADERS).increment(1);

        let result = process_neutron_frame(fbb, frame, src_ip, config, &mut sink);

        if let Err(e) = result {
            warn!("Error processing packet: {}", e);
            counter!(PROCESSING_ERRORS).increment(1);
            counter!(PROCESSING_ERRORS_BY_IP, "ip" => src_ip.to_string()).increment(1);
        }
    }
}

/// Extract individual UDP messages from UDP data which may contain multiple messages.
///
/// Input: a slice of binary UDP data
///
/// Output: a vector of UDP messages (views onto the underlying byte-slice)
fn packet_to_frames(udp: &[u8]) -> Vec<UdpMessageView<'_>> {
    let mut result = vec![];
    let mut offset = 0;

    while offset < udp.len() {
        if let Some(content) = udp.get(offset..) {
            match UdpMessageView::new(content) {
                Ok(view) => {
                    offset += view.total_length_bytes();
                    result.push(view);
                }
                Err(InvalidMessageReason::ContentTooShort)
                | Err(InvalidMessageReason::MissingHeaderMarker) => {
                    if content.iter().any(|&e| e != 0) {
                        warn!("Packet with non-zero-length data (shorter than length of a header)");
                        counter!(INCOMING_UDP_PACKET_TOO_SHORT).increment(1);
                    }
                    break;
                }
                Err(InvalidMessageReason::DeclaredLengthTooShort(length)) => {
                    warn!(
                        "Packet with invalid declared length {} (shorter than length of a header)",
                        length
                    );
                    counter!(INCOMING_UDP_INVALID_HEADER_DECLARED_LENGTH_TOO_SHORT).increment(1);
                    break;
                }
                Err(InvalidMessageReason::DeclaredLengthTooLong(length)) => {
                    warn!(
                        "Packet with invalid declared length {} on content buffer of length {}",
                        length,
                        content.len()
                    );
                    counter!(INCOMING_UDP_INVALID_HEADER_DECLARED_LENGTH_TOO_LONG).increment(1);
                    break;
                }
            }
        } else {
            break;
        }
    }
    result
}

/// Convert a neutron data packet to flatbuffers messages.
fn process_neutron_frame<F>(
    fbb: &mut FlatBufferBuilder,
    message: UdpMessageView,
    src_ip: &IpAddr,
    config: &EventUdpToKafkaConfig,
    mut sink: F,
) -> anyhow::Result<()>
where
    F: FnMut(&[u8]),
{
    let frame_sync_time_ns_since_epoch = message
        .gps_time()
        .nanoseconds_since_epoch()
        .with_context(|| {
            format!(
                "Invalid frame header; timestamp {:?} is invalid",
                message.gps_time()
            )
        })?;

    let system_time_now_ns: u64 = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_nanos()
        .try_into()?;
    let time_diff_ns = system_time_now_ns.abs_diff(frame_sync_time_ns_since_epoch);
    gauge!(SYSTEM_GPS_CLOCK_DRIFT).set(time_diff_ns as f64);

    if time_diff_ns > config.allowed_gps_system_clock_drift_ns {
        counter!(LARGE_CLOCK_DRIFT_MESSAGES).increment(1);
        warn!(
            "GPS time very different from system time (src_IP={src_ip}, GPS={frame_sync_time_ns_since_epoch} system={system_time_now_ns} diff={time_diff_ns} ns)"
        );
    }

    let is_streaming_control_board = src_ip == &config.streaming_control_board_ip;

    // The period number and PPP only ever come from the streaming control board packets.
    //
    // This is to prevent duplicate frames appearing in downstream consumers, such as
    // `kafka_event_aggregator`, if one of these messages was delayed - either at the
    // streaming/UDP level, or during transmission via the `_rawEvents` Kafka stream.
    //
    // Vetoes are always transmitted, as some vetoes could be generated locally on each
    // detector board. Downstream consumers, such as `kafka_event_aggregator`, will OR
    // together vetoes from the streaming control board and from each individual detector
    // module, when assembling a frame.
    if is_streaming_control_board {
        counter!(STREAMING_CONTROL_BOARD_FRAMES).increment(1);
    }

    debug!(
        "Frame header (packet format = {}, board = {}, vetoes = {}, period = {}, ppp = {}, GPS time = {})",
        message.packet_format_code(),
        message.board_type(),
        message.vetoes(),
        message.period_number(),
        message.ppp_per_frame(config),
        frame_sync_time_ns_since_epoch,
    );

    send_pu00(
        fbb,
        "event_udp_to_kafka",
        0,
        frame_sync_time_ns_since_epoch,
        Some(message.vetoes()),
        is_streaming_control_board.then_some(message.period_number().into()),
        is_streaming_control_board.then_some(message.ppp_per_frame(config)),
        &mut sink,
    );

    let events = parse_board_data(
        message.packet_format_code(),
        message.board_specific_parameters(),
        message.data_bytes(),
        message.frame_sync_delay_us(),
    )?;

    if !events.is_empty() {
        counter!(NEUTRON_EVENTS).increment(events.len() as u64);

        send_ev44(
            fbb,
            "event_udp_to_kafka",
            0,
            frame_sync_time_ns_since_epoch,
            events.time_of_flight(),
            events.pixel_id(),
            &mut sink,
        );
    }
    Ok(())
}

/// Encode data to ev44 format
fn send_ev44<F>(
    bldr: &mut FlatBufferBuilder,
    source_name: &str,
    message_id: u64,
    pulse_time: u64,
    tofs: &[i32],
    det_ids: &[i32],
    mut sink: F,
) where
    F: FnMut(&[u8]),
{
    bldr.reset();

    let args = Event44MessageArgs {
        source_name: Some(bldr.create_string(source_name)),
        message_id: message_id as i64,
        reference_time: Some(bldr.create_vector(&[pulse_time as i64])),
        reference_time_index: Some(bldr.create_vector(&[0])),
        time_of_flight: Some(bldr.create_vector(tofs)),
        pixel_id: Some(bldr.create_vector(det_ids)),
    };

    let ev44_offset = Event44Message::create(bldr, &args);
    finish_event_44_message_buffer(bldr, ev44_offset);
    sink(bldr.finished_data());
}

#[allow(clippy::too_many_arguments)]
fn send_pu00<F>(
    bldr: &mut FlatBufferBuilder,
    source_name: &str,
    message_id: u64,
    pulse_time: u64,
    vetos: Option<u32>,
    period_number: Option<u32>,
    proton_charge: Option<f32>,
    mut sink: F,
) where
    F: FnMut(&[u8]),
{
    bldr.reset();

    let args = Pu00MessageArgs {
        source_name: Some(bldr.create_string(source_name)),
        message_id: message_id as i64,
        reference_time: pulse_time as i64,
        vetos,
        period_number,
        proton_charge,
    };

    let pu00_offset = Pu00Message::create(bldr, &args);
    finish_pu_00_message_buffer(bldr, pu00_offset);
    sink(bldr.finished_data());
}

#[cfg(test)]
mod tests {
    use crate::config::EventUdpToKafkaConfig;
    use crate::data_processing::process_udp_bytes_to_kafka;
    use crate::packet_formats::TestablePacketFormat;
    use crate::packet_formats::packet_format_1::PacketFormat1;
    use crate::testing::{make_udp_header, make_udp_packet};
    use flatbuffers::FlatBufferBuilder;
    use isis_streaming_data_types::{DeserializedMessage, deserialize_message};
    use std::net::Ipv4Addr;

    #[test]
    fn test_process_empty_events() {
        let raw_data = make_udp_header::<PacketFormat1>(0, 123);

        let mut msgs = vec![];
        process_udp_bytes_to_kafka(
            &mut FlatBufferBuilder::new(),
            &raw_data,
            &Ipv4Addr::new(192, 168, 1, 1).into(),
            &EventUdpToKafkaConfig::make_testing_config(),
            |msg| {
                msgs.push(msg.to_vec());
            },
        );

        // pu00 only, no ev44
        assert_eq!(msgs.len(), 1);

        match deserialize_message(&msgs[0]) {
            Ok(DeserializedMessage::PulseMetadataPu00(_)) => {}
            _ => panic!("Incorrect message type"),
        }
    }

    #[test]
    fn test_full_process_events() {
        let num_events = 2;
        let raw_data = make_udp_packet::<PacketFormat1>(num_events, 123);

        let n_bytes = raw_data.len();

        assert_eq!(n_bytes, 64 + num_events * 8);

        let ip = Ipv4Addr::new(192, 168, 1, 1);

        let mut msgs = vec![];
        process_udp_bytes_to_kafka(
            &mut FlatBufferBuilder::new(),
            &raw_data,
            &ip.into(),
            &EventUdpToKafkaConfig::make_testing_config(),
            |msg| {
                msgs.push(msg.to_vec());
            },
        );

        assert_eq!(msgs.len(), 2); // pu00, ev44
        match deserialize_message(&msgs[1]) {
            Ok(DeserializedMessage::EventDataEv44(msg)) => {
                assert_eq!(msg.reference_time().get(0), 1776359375123456789);
                assert_eq!(msg.time_of_flight().unwrap().len(), 2);

                assert_eq!(
                    msg.time_of_flight().unwrap().get(0),
                    PacketFormat1::FAKE_EVENT_TOF
                );
                assert_eq!(
                    msg.time_of_flight().unwrap().get(1),
                    PacketFormat1::FAKE_EVENT_TOF
                );

                assert_eq!(
                    msg.pixel_id().unwrap().get(0),
                    PacketFormat1::FAKE_EVENT_PIXEL
                );
                assert_eq!(
                    msg.pixel_id().unwrap().get(1),
                    PacketFormat1::FAKE_EVENT_PIXEL
                );
            }
            _ => panic!("Could not deserialize"),
        }
    }

    #[test]
    fn test_full_process_events_with_trailing_padding_zeros() {
        let mut raw_data = make_udp_packet::<PacketFormat1>(2, 123);

        // Trailing padding zeros
        raw_data.extend_from_slice(&[0; 1001]);

        let ip = Ipv4Addr::new(192, 168, 1, 1);

        let mut msgs = vec![];
        process_udp_bytes_to_kafka(
            &mut FlatBufferBuilder::new(),
            &raw_data,
            &ip.into(),
            &EventUdpToKafkaConfig::make_testing_config(),
            |msg| {
                msgs.push(msg.to_vec());
            },
        );

        assert_eq!(msgs.len(), 2); // one pu00, one ev44
        match deserialize_message(&msgs[1]) {
            Ok(DeserializedMessage::EventDataEv44(msg)) => {
                assert_eq!(msg.reference_time().get(0), 1776359375123456789);
                assert_eq!(msg.time_of_flight().unwrap().len(), 2);

                assert_eq!(
                    msg.time_of_flight().unwrap().get(0),
                    PacketFormat1::FAKE_EVENT_TOF
                );
                assert_eq!(
                    msg.time_of_flight().unwrap().get(1),
                    PacketFormat1::FAKE_EVENT_TOF
                );

                assert_eq!(
                    msg.pixel_id().unwrap().get(0),
                    PacketFormat1::FAKE_EVENT_PIXEL
                );
                assert_eq!(
                    msg.pixel_id().unwrap().get(1),
                    PacketFormat1::FAKE_EVENT_PIXEL
                );
            }
            _ => panic!("Could not deserialize"),
        }
    }

    #[test]
    fn test_full_process_multiple_events() {
        let mut raw_data = make_udp_packet::<PacketFormat1>(2, 12);
        raw_data.extend_from_slice(&make_udp_packet::<PacketFormat1>(2, 34));

        let ip = Ipv4Addr::new(192, 168, 1, 1);

        let mut msgs = vec![];
        process_udp_bytes_to_kafka(
            &mut FlatBufferBuilder::new(),
            &raw_data,
            &ip.into(),
            &EventUdpToKafkaConfig::make_testing_config(),
            |msg| {
                msgs.push(msg.to_vec());
            },
        );

        assert_eq!(msgs.len(), 4); // pu00, ev44, pu00, ev44
        for msg in msgs {
            match deserialize_message(&msg) {
                Ok(DeserializedMessage::EventDataEv44(msg)) => {
                    assert_eq!(msg.reference_time().get(0), 1776359375123456789);
                    assert_eq!(msg.time_of_flight().unwrap().len(), 2);

                    assert_eq!(
                        msg.time_of_flight().unwrap().get(0),
                        PacketFormat1::FAKE_EVENT_TOF
                    );
                    assert_eq!(
                        msg.time_of_flight().unwrap().get(1),
                        PacketFormat1::FAKE_EVENT_TOF
                    );

                    assert_eq!(
                        msg.pixel_id().unwrap().get(0),
                        PacketFormat1::FAKE_EVENT_PIXEL
                    );
                    assert_eq!(
                        msg.pixel_id().unwrap().get(1),
                        PacketFormat1::FAKE_EVENT_PIXEL
                    );
                }
                Ok(DeserializedMessage::PulseMetadataPu00(_)) => {}
                _ => panic!("Could not deserialize msg"),
            }
        }
    }
}
