use protocol::{
    AuthenticationRejection, AuthenticationRequest, ClientId, Frame, Packet, RequestId,
};

pub fn an_access_token() -> &'static str {
    "abc"
}

pub fn an_authentication_frame() -> Frame<'static> {
    Frame {
        request_id: RequestId(1),
        packet: Packet::Authenticate(AuthenticationRequest::new(an_access_token())),
    }
}

pub fn authentication_bytes() -> Vec<u8> {
    vec![0, 7, 11, 1, 10, 3, b'a', b'b', b'c']
}

pub fn authentication_wire_cases() -> [(Frame<'static>, Vec<u8>); 5] {
    let reply = |packet| Frame {
        packet,
        ..an_authentication_frame()
    };
    [
        (an_authentication_frame(), authentication_bytes()),
        (
            reply(Packet::AuthenticationAccepted(ClientId(42))),
            vec![0, 4, 11, 1, 11, 42],
        ),
        (
            reply(Packet::AuthenticationRejected(
                AuthenticationRejection::InvalidCredentials,
            )),
            vec![0, 4, 11, 1, 12, 0],
        ),
        (
            reply(Packet::AuthenticationRejected(
                AuthenticationRejection::Unavailable,
            )),
            vec![0, 4, 11, 1, 12, 1],
        ),
        (
            reply(Packet::AuthenticationRejected(
                AuthenticationRejection::Required,
            )),
            vec![0, 4, 11, 1, 12, 2],
        ),
    ]
}
