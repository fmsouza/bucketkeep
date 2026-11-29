pub fn read(p: *const u8) -> u8 {
    // SAFETY: p comes from bk_alloc and points at one initialised byte.
    unsafe { *p }
}
