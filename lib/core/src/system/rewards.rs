use crate::types::*;

pub fn get_pool_score(assigned: StorageUnits, blacklisted: StorageUnits) -> u128 {
    if blacklisted >= assigned {
        return 0;
    }

    assigned.saturating_sub(blacklisted).as_u128()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn score_basic() {
        let s = get_pool_score(StorageUnits::mb(1000), StorageUnits::mb(200));
        assert_eq!(s, 800u128 * StorageUnits::MB as u128);

        // Fully blacklisted
        let s2 = get_pool_score(StorageUnits::mb(1000), StorageUnits::mb(1000));
        assert_eq!(s2, 0);

        // Over-blacklisted
        let s3 = get_pool_score(StorageUnits::mb(1000), StorageUnits::mb(1200));
        assert_eq!(s3, 0);
    }
}
