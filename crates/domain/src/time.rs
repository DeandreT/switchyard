pub use domain_scalars::Timestamp;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deadlines_saturate_instead_of_wrapping() {
        let deadline = Timestamp::from_millis(u64::MAX - 1).saturating_add_millis(1_000);
        assert_eq!(deadline, Timestamp::from_millis(u64::MAX));
        assert!(deadline > Timestamp::from_millis(u64::MAX - 1));
    }
}
