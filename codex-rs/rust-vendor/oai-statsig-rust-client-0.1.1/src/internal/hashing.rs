#[must_use]
pub(crate) fn djb2(input: &str) -> String {
    let mut hasher = Djb2Hasher::default();
    hasher.update(input);
    hasher.finish().to_string()
}

#[must_use]
pub(crate) fn djb2_u32(input: &str) -> u32 {
    let mut hasher = Djb2Hasher::default();
    hasher.update(input);
    hasher.finish()
}

#[derive(Default)]
pub(crate) struct Djb2Hasher {
    hash: i32,
}

impl Djb2Hasher {
    pub(crate) fn update(&mut self, input: &str) {
        for character in input.encode_utf16() {
            self.hash = self
                .hash
                .wrapping_shl(5)
                .wrapping_sub(self.hash)
                .wrapping_add(character as i32);
        }
    }

    #[must_use]
    pub(crate) fn finish(&self) -> u32 {
        self.hash as u32
    }
}
