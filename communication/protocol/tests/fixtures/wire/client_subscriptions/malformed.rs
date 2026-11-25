pub fn client_subscription_frames_with_unknown_rejections() -> [Vec<u8>; 2] {
    [vec![0, 4, 11, 1, 21, 4], vec![0, 4, 11, 1, 24, 4]]
}

pub fn client_subscription_frames_with_missing_identifiers() -> [Vec<u8>; 4] {
    [
        vec![0, 3, 11, 1, 19],
        vec![0, 4, 11, 1, 19, 2],
        vec![0, 3, 11, 1, 22],
        vec![0, 4, 11, 1, 22, 2],
    ]
}

pub fn client_subscription_frames_with_overflowing_identifiers() -> [Vec<u8>; 4] {
    [
        vec![
            0, 14, 11, 1, 19, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2, 3,
        ],
        vec![0, 9, 11, 1, 19, 2, 255, 255, 255, 255, 16],
        vec![
            0, 14, 11, 1, 22, 255, 255, 255, 255, 255, 255, 255, 255, 255, 2, 3,
        ],
        vec![0, 9, 11, 1, 22, 2, 255, 255, 255, 255, 16],
    ]
}

pub fn client_subscription_frames_with_truncated_varints() -> [Vec<u8>; 4] {
    [
        vec![0, 4, 11, 1, 19, 128],
        vec![0, 5, 11, 1, 19, 2, 128],
        vec![0, 4, 11, 1, 22, 128],
        vec![0, 5, 11, 1, 22, 2, 128],
    ]
}

pub fn client_subscription_frames_with_trailing_bytes() -> [Vec<u8>; 2] {
    [
        vec![0, 6, 11, 1, 19, 2, 3, 0],
        vec![0, 6, 11, 1, 22, 2, 3, 0],
    ]
}

pub fn incomplete_client_subscription_frames() -> [Vec<u8>; 2] {
    [vec![0, 5, 11, 1, 19, 2], vec![0, 5, 11, 1, 22, 2]]
}
