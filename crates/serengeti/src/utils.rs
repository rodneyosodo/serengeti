//! Topic matching and wildcard helpers.
//!
//! Serengeti treats topics as `/`-separated levels; `+` matches one level and
//! `#` matches the remaining levels (including zero). Topics starting with `$`
//! are not matched by wildcard-first filters.

/// Whether a topic filter contains wildcards (`+` or `#`). Filters
/// without wildcards can be resolved by exact key lookup instead of a
/// scan over every retained message / ACL rule.
#[inline]
pub fn has_wildcards(pattern: &str) -> bool {
    pattern.bytes().any(|b| b == b'+' || b == b'#')
}

/// Check if a publish topic matches a subscription pattern
/// Handles MQTT wildcards:
/// - '+' matches a single level
/// - '#' matches multiple levels (must be last)
pub fn topic_matches(publish_topic: &str, subscription: &str) -> bool {
    // Topics beginning with `$` (e.g. $SYS/...) are never matched by a
    // wildcard-first filter [MQTT-4.7.2-1]; the filter must itself
    // begin with `$` to match them.
    if publish_topic.starts_with('$') && subscription.starts_with(['+', '#']) {
        return false;
    }

    if publish_topic == subscription {
        return true;
    }

    let mut pub_parts = publish_topic.split('/');
    let mut sub_parts = subscription.split('/');

    loop {
        match (pub_parts.next(), sub_parts.next()) {
            (_, Some("#")) => return true,
            (Some(_), Some("+")) => continue,
            (Some(pub_part), Some(sub_part)) if pub_part == sub_part => continue,
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exact_match() {
        assert!(topic_matches("home/kitchen/temp", "home/kitchen/temp"));
        assert!(!topic_matches("home/kitchen/temp", "home/bedroom/temp"));
    }

    #[test]
    fn test_single_level_wildcard() {
        assert!(topic_matches("home/kitchen/temp", "home/+/temp"));
        assert!(topic_matches("home/bedroom/temp", "home/+/temp"));
        assert!(topic_matches("home/kitchen/temp", "+/kitchen/temp"));
        assert!(!topic_matches("home/kitchen/temp", "home/+/humidity"));
    }

    #[test]
    fn test_multi_level_wildcard() {
        assert!(topic_matches("home/kitchen/temp", "home/#"));
        assert!(topic_matches("home/kitchen/temp/sensor1", "home/#"));
        assert!(topic_matches("home", "home/#"));
        assert!(!topic_matches("office/temp", "home/#"));
    }

    #[test]
    fn test_combined_wildcards() {
        assert!(topic_matches("home/kitchen/temp/sensor1", "home/+/temp/#"));
        assert!(topic_matches("home/bedroom/temp", "home/+/temp/#"));
        assert!(!topic_matches("home/kitchen/humidity", "home/+/temp/#"));
    }

    #[test]
    fn test_root_wildcard() {
        assert!(topic_matches("anything/here", "#"));
        assert!(topic_matches("a/b/c/d", "#"));
    }
}
