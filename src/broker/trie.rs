use std::collections::HashMap;
use std::sync::Arc;

/// Subscriber identifiers are reference counted so matching a publish does
/// not allocate or copy a `String` for every subscriber.
pub type SubscriberId = Arc<str>;

/// Split a topic string into (current_level, remaining) without allocation.
/// `remaining` is `None` when there are no more levels, so that empty levels
/// (e.g. the trailing level of `a/`) are preserved and `a/` stays distinct from `a`.
#[inline]
fn split_first(level: &str) -> (&str, Option<&str>) {
    match level.find('/') {
        Some(pos) => (&level[..pos], Some(&level[pos + 1..])),
        None => (level, None),
    }
}

/// Child edges of a trie node. Most nodes have very few children, so they
/// live in a plain `Vec` — linear scans over a handful of short level
/// strings beat hashing, and an empty `Vec` costs no allocation and far
/// less memory than an empty `HashMap`. Nodes with many children (a
/// broker can easily have thousands of sibling topics) promote to a
/// `HashMap` so lookup stays O(1). The map variant is boxed to keep the
/// node compact.
#[derive(Debug)]
#[allow(clippy::box_collection)] // Boxing keeps TrieNode at 88 bytes; intentional.
enum Children {
    Small(Vec<(Box<str>, TrieNode)>),
    Large(Box<HashMap<Box<str>, TrieNode>>),
}

impl Default for Children {
    fn default() -> Self {
        Children::Small(Vec::new())
    }
}

/// Above this many children a node promotes from `Small` to `Large`.
const LARGE_CHILDREN_THRESHOLD: usize = 16;

/// Insert `client_id` into a subscriber list, returning `true` if newly
/// added. Subscriber sets are almost always tiny (one fan-out topic
/// rarely has hundreds of subscribers), so a linear scan is cheaper —
/// and much smaller — than a `HashSet` per trie node.
#[inline]
fn insert_subscriber(list: &mut Vec<SubscriberId>, client_id: SubscriberId) -> bool {
    if list.contains(&client_id) {
        return false;
    }
    list.push(client_id);
    true
}

/// A node in the topic trie representing one level of the topic hierarchy
#[derive(Debug, Default)]
struct TrieNode {
    /// Clients subscribed at this exact path
    subscribers: Vec<SubscriberId>,
    /// Children nodes for exact topic level matches
    children: Children,
    /// Single-level wildcard '+' node
    single_wildcard: Option<Box<TrieNode>>,
    /// Multi-level wildcard '#' subscribers (terminal node)
    multi_wildcard_subscribers: Vec<SubscriberId>,
}

impl TrieNode {
    fn new() -> Self {
        Self::default()
    }

    #[inline]
    fn children_is_empty(&self) -> bool {
        match &self.children {
            Children::Small(list) => list.is_empty(),
            Children::Large(map) => map.is_empty(),
        }
    }

    #[inline]
    fn child(&self, level: &str) -> Option<&TrieNode> {
        match &self.children {
            Children::Small(list) => list.iter().find(|(k, _)| &**k == level).map(|(_, n)| n),
            Children::Large(map) => map.get(level),
        }
    }

    #[inline]
    fn child_mut(&mut self, level: &str) -> Option<&mut TrieNode> {
        match &mut self.children {
            Children::Small(list) => list.iter_mut().find(|(k, _)| &**k == level).map(|(_, n)| n),
            Children::Large(map) => map.get_mut(level),
        }
    }

    fn remove_child(&mut self, level: &str) {
        match &mut self.children {
            Children::Small(list) => {
                if let Some(pos) = list.iter().position(|(k, _)| &**k == level) {
                    list.swap_remove(pos);
                }
            }
            Children::Large(map) => {
                map.remove(level);
            }
        }
    }

    /// Get or create the child node for `level`, promoting a `Small`
    /// child list to a `Large` map once it outgrows linear scans.
    fn child_or_insert(&mut self, level: &str) -> &mut TrieNode {
        if let Children::Small(list) = &self.children
            && list.len() > LARGE_CHILDREN_THRESHOLD
        {
            let Children::Small(list) = std::mem::take(&mut self.children) else {
                unreachable!()
            };
            self.children = Children::Large(Box::new(list.into_iter().collect()));
        }
        match &mut self.children {
            Children::Small(list) => {
                if let Some(pos) = list.iter().position(|(k, _)| &**k == level) {
                    &mut list[pos].1
                } else {
                    list.push((Box::from(level), TrieNode::new()));
                    &mut list.last_mut().expect("just pushed").1
                }
            }
            Children::Large(map) => {
                if !map.contains_key(level) {
                    map.insert(Box::from(level), TrieNode::new());
                }
                map.get_mut(level).expect("child present")
            }
        }
    }

    /// Insert a subscriber into the trie at this node's level
    fn insert(&mut self, remaining: Option<&str>, client_id: SubscriberId) -> bool {
        let Some(remaining) = remaining else {
            return insert_subscriber(&mut self.subscribers, client_id);
        };

        let (current, rest) = split_first(remaining);

        match current {
            "#" => insert_subscriber(&mut self.multi_wildcard_subscribers, client_id),
            "+" => {
                let node = self
                    .single_wildcard
                    .get_or_insert_with(|| Box::new(TrieNode::new()));
                node.insert(rest, Arc::clone(&client_id))
            }
            _ => {
                let node = self.child_or_insert(current);
                node.insert(rest, client_id)
            }
        }
    }

    /// Remove a subscriber from a list, returning `true` if present.
    #[inline]
    fn remove_subscriber(list: &mut Vec<SubscriberId>, client_id: &str) -> bool {
        match list.iter().position(|id| &**id == client_id) {
            Some(pos) => {
                list.swap_remove(pos);
                true
            }
            None => false,
        }
    }

    /// Remove a subscriber from the trie
    fn remove(&mut self, remaining: Option<&str>, client_id: &str) -> (bool, bool) {
        let Some(remaining) = remaining else {
            let removed = Self::remove_subscriber(&mut self.subscribers, client_id);
            return (removed, self.is_empty());
        };

        let (current, rest) = split_first(remaining);
        let mut removed = false;

        match current {
            "#" => {
                removed = Self::remove_subscriber(&mut self.multi_wildcard_subscribers, client_id);
            }
            "+" => {
                if let Some(node) = &mut self.single_wildcard {
                    let (child_removed, empty) = node.remove(rest, client_id);
                    removed = child_removed;
                    if empty {
                        self.single_wildcard = None;
                    }
                }
            }
            _ => {
                if let Some(node) = self.child_mut(current) {
                    let (child_removed, empty) = node.remove(rest, client_id);
                    removed = child_removed;
                    if empty {
                        self.remove_child(current);
                    }
                }
            }
        }

        (removed, self.is_empty())
    }

    /// Remove every subscription belonging to one client.
    fn remove_all(&mut self, client_id: &str) -> (bool, bool) {
        let mut removed = Self::remove_subscriber(&mut self.subscribers, client_id);
        removed |= Self::remove_subscriber(&mut self.multi_wildcard_subscribers, client_id);

        if let Some(node) = &mut self.single_wildcard {
            let (child_removed, empty) = node.remove_all(client_id);
            removed |= child_removed;
            if empty {
                self.single_wildcard = None;
            }
        }

        match &mut self.children {
            Children::Small(list) => {
                list.retain_mut(|(_, node)| {
                    let (child_removed, empty) = node.remove_all(client_id);
                    removed |= child_removed;
                    !empty
                });
            }
            Children::Large(map) => {
                map.retain(|_, node| {
                    let (child_removed, empty) = node.remove_all(client_id);
                    removed |= child_removed;
                    !empty
                });
            }
        }

        (removed, self.is_empty())
    }

    /// Check if this node has no subscribers or children
    fn is_empty(&self) -> bool {
        self.subscribers.is_empty()
            && self.children_is_empty()
            && self.single_wildcard.is_none()
            && self.multi_wildcard_subscribers.is_empty()
    }

    /// Find all subscribers matching a publish topic
    fn find_matching(&self, remaining: Option<&str>, result: &mut Vec<SubscriberId>) {
        result.extend(self.multi_wildcard_subscribers.iter().cloned());

        let Some(remaining) = remaining else {
            result.extend(self.subscribers.iter().cloned());
            return;
        };

        let (current, rest) = split_first(remaining);

        if let Some(node) = self.child(current) {
            node.find_matching(rest, result);
        }

        if let Some(node) = &self.single_wildcard {
            node.find_matching(rest, result);
        }
    }
}

/// Topic trie for efficient O(L) subscription matching where L is topic depth
/// Compared to O(N) where N is number of subscriptions
#[derive(Debug, Default)]
pub struct TopicTrie {
    root: TrieNode,
}

impl TopicTrie {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a subscription into the trie
    /// Time complexity: O(L) where L is the number of topic levels
    pub fn insert(&mut self, topic: &str, client_id: &str) -> bool {
        self.root.insert(Some(topic), Arc::from(client_id))
    }

    /// Remove a subscription from the trie
    /// Time complexity: O(L) where L is the number of topic levels
    pub fn remove(&mut self, topic: &str, client_id: &str) -> bool {
        self.root.remove(Some(topic), client_id).0
    }

    /// Remove every subscription owned by `client_id`. Used when a clean
    /// session disconnects or is taken over.
    pub fn remove_all(&mut self, client_id: &str) -> bool {
        self.root.remove_all(client_id).0
    }

    /// Find all clients subscribed to a topic (handles wildcards in subscriptions)
    /// Time complexity: O(L * B) where L is topic depth and B is branching factor
    /// In practice, B is small (usually 1-3 branches per level), making this O(L)
    /// This is much better than O(N) linear scan of all subscriptions
    pub fn find_matching(&self, topic: &str) -> Vec<SubscriberId> {
        let mut result = Vec::new();
        self.root.find_matching(Some(topic), &mut result);
        // Overlapping filters can produce the same subscriber more than once.
        // Sorting pointer-sized `Arc`s and deduplicating avoids allocating a
        // per-publish `HashSet`.
        result.sort_unstable();
        result.dedup();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn has(matches: &[SubscriberId], id: &str) -> bool {
        matches.iter().any(|m| m.as_ref() == id)
    }

    #[test]
    fn test_exact_match() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1");
        trie.insert("home/bedroom/temp", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));

        let matches = trie.find_matching("home/livingroom/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_single_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);

        let matches = trie.find_matching("home/kitchen/temp/sensor");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multi_level_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("home/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("office/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_combined_wildcards() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp/sensor1");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("home/bedroom/temp");
        assert_eq!(matches.len(), 1);

        let matches = trie.find_matching("home/kitchen/humidity");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_multiple_subscribers() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client2");
        trie.insert("home/kitchen/temp", "client3");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 3);
        assert!(has(&matches, "client1"));
        assert!(has(&matches, "client2"));
        assert!(has(&matches, "client3"));
    }

    #[test]
    fn test_root_wildcard() {
        let mut trie = TopicTrie::new();
        trie.insert("#", "client1");

        let matches = trie.find_matching("anything/here");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));

        let matches = trie.find_matching("a/b/c/d");
        assert_eq!(matches.len(), 1);
    }

    #[test]
    fn test_remove_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/kitchen/temp", "client1");
        trie.insert("home/kitchen/temp", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/kitchen/temp", "client1");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));

        trie.remove("home/kitchen/temp", "client2");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 0);
    }

    #[test]
    fn test_remove_wildcard_subscription() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/#", "client2");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 2);

        trie.remove("home/+/temp", "client1");
        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client2"));
    }

    #[test]
    fn test_same_client_multiple_subscriptions() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client1");

        let matches = trie.find_matching("home/kitchen/temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));
    }

    #[test]
    fn test_edge_case_empty_level() {
        let mut trie = TopicTrie::new();
        trie.insert("home//temp", "client1");

        let matches = trie.find_matching("home//temp");
        assert_eq!(matches.len(), 1);
        assert!(has(&matches, "client1"));
    }

    #[test]
    fn test_performance_many_subscriptions() {
        let mut trie = TopicTrie::new();

        for i in 0..1000 {
            trie.insert(&format!("home/room{}/temp", i), &format!("client{}", i));
        }
        trie.insert("home/+/temp", "wildcard_client");
        trie.insert("home/#", "catch_all");

        let matches = trie.find_matching("home/room500/temp");
        assert!(has(&matches, "client500"));
        assert!(has(&matches, "wildcard_client"));
        assert!(has(&matches, "catch_all"));
        assert_eq!(matches.len(), 3);
    }

    #[test]
    fn test_trailing_slash_is_distinct_level() {
        let mut trie = TopicTrie::new();
        trie.insert("a/", "client1");
        trie.insert("a", "client2");

        assert!(has(&trie.find_matching("a/"), "client1"));
        assert!(has(&trie.find_matching("a"), "client2"));

        trie.remove("a/", "client1");
        assert!(trie.find_matching("a/").is_empty());
        assert!(has(&trie.find_matching("a"), "client2"));
    }
    #[test]
    fn test_node_size_is_compact() {
        // Regression guard for the memory goal: a node used to carry two
        // HashSets and a HashMap (~152 bytes before allocations). Compact
        // Vec subscriber lists plus a hybrid child map keep it under 96
        // bytes; every subscription level saves the difference for the
        // life of the broker.
        let size = std::mem::size_of::<TrieNode>();
        assert!(size <= 96, "TrieNode is {size} bytes, expected <= 96");
    }

    #[test]
    fn test_many_sibling_topics_promote_children() {
        // More than LARGE_CHILDREN_THRESHOLD siblings forces the Small ->
        // Large promotion; lookups and removals must keep working.
        let mut trie = TopicTrie::new();
        for i in 0..100 {
            trie.insert(&format!("root/leaf{i}"), &format!("client{i}"));
        }
        assert!(has(&trie.find_matching("root/leaf42"), "client42"));
        assert!(has(&trie.find_matching("root/leaf99"), "client99"));
        assert!(trie.find_matching("root/leaf100").is_empty());
        trie.remove("root/leaf42", "client42");
        assert!(trie.find_matching("root/leaf42").is_empty());
        assert!(has(&trie.find_matching("root/leaf43"), "client43"));
        // Reinsert after removal.
        trie.insert("root/leaf42", "client42");
        assert!(has(&trie.find_matching("root/leaf42"), "client42"));
        assert!(trie.remove_all("client42"));
        assert!(trie.find_matching("root/leaf42").is_empty());
        assert!(has(&trie.find_matching("root/leaf43"), "client43"));
    }

    #[test]
    fn test_remove_all_client_subscriptions() {
        let mut trie = TopicTrie::new();
        trie.insert("home/+/temp", "client1");
        trie.insert("home/kitchen/#", "client1");
        trie.insert("home/kitchen/temp", "client2");

        assert!(trie.remove_all("client1"));
        assert!(
            trie.find_matching("home/kitchen/temp")
                .iter()
                .all(|id| id.as_ref() != "client1")
        );
        assert!(has(&trie.find_matching("home/kitchen/temp"), "client2"));
        assert!(!trie.remove_all("missing"));
    }
}
