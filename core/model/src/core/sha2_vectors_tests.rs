//! The published vectors of SHA-256 and SHA-384 (FIPS 180, and the million letters of its examples).
//!
//! `sha2` has code of its own for each processor, and a stored digest must be the same on each. The digests are written in
//! pieces of several lengths, as the digest functions of the crates write them: a piece can end inside a block.

use sha2::{Digest, Sha256, Sha384};

fn hex(digest: &[u8]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn digest_in_pieces<D: Digest>(text: &[u8], piece: usize) -> String {
    let mut digest = D::new();
    for part in text.chunks(piece) {
        digest.update(part);
    }
    hex(&digest.finalize())
}

#[test]
fn each_published_vector_has_its_digest_in_pieces_of_each_length() {
    let million = vec![b'a'; 1_000_000];
    let vectors: [(&[u8], &str, &str); 4] = [
        (
            b"",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc7bf63f6e1da274edebfe76f65fbd51ad2f14898b95b",
        ),
        (
            b"abc",
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7",
        ),
        (
            b"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu",
            "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1",
            "09330c33f71147e83d192fc782cd1b4753111b173b3b05d22fa08086e3b0f712fcc7c71a557e2db966c3e9fa91746039",
        ),
        (
            &million,
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
            "9d0e1809716474cb086e834e310a4a1ced149e9c00f248527972cec5704c2a5b07b8b3dc38ecc4ebae97ddd87f3d8985",
        ),
    ];
    for (text, sha256, sha384) in vectors {
        for piece in [1, 7, 63, 64, 65, 127, 128, 129, 1_000_000] {
            let name = format!("{} bytes in pieces of {piece}", text.len());
            assert_eq!(digest_in_pieces::<Sha256>(text, piece), sha256, "{name}");
            assert_eq!(digest_in_pieces::<Sha384>(text, piece), sha384, "{name}");
        }
    }
}
