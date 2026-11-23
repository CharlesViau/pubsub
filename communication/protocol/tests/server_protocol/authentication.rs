use crate::fixtures::server_protocol::*;
use crate::fixtures::*;
use protocol::{AuthenticationRejection, AuthenticationRequest, Packet, ServerProtocol};

#[test]
fn authentication_preserves_the_borrowed_token() {
    let protocol = a_server_protocol().build();
    let token = an_access_token().to_owned();

    let request = protocol
        .authentication_request(Packet::Authenticate(AuthenticationRequest::new(&token)))
        .unwrap();

    assert!(std::ptr::eq(request.access_token(), token.as_str()));
}

#[test]
fn every_other_packet_requires_authentication() {
    let protocol = a_server_protocol().build();

    for packet in packets_requiring_authentication() {
        let request = protocol.authentication_request(packet);

        assert_eq!(
            request,
            Err(AuthenticationRejection::Required),
            "{packet:?}"
        );
    }
}
