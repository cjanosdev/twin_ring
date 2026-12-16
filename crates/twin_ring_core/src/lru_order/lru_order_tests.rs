use super::*;
use std::collections::VecDeque;

fn keys(order: &LruOrder) -> Vec<&str> {
    order.iter().map(String::as_str).collect()
}

/// The reference behaviour: the old linear-search queue.
fn reference_remove(queue: &mut VecDeque<String>, key: &str) -> bool {
    match queue.iter().position(|k| k == key) {
        Some(pos) => {
            queue.remove(pos);
            true
        }
        None => false,
    }
}

#[test]
fn new_keys_go_to_the_back_and_pop_from_the_front() {
    let mut order = LruOrder::with_capacity(4);
    order.push_back("a".into());
    order.push_back("b".into());
    order.push_back("c".into());
    assert_eq!(keys(&order), ["a", "b", "c"]);
    assert_eq!(order.pop_front().as_deref(), Some("a"));
    assert_eq!(keys(&order), ["b", "c"]);
    assert_eq!(order.len(), 2);
}

#[test]
fn touch_moves_a_key_to_the_back_without_duplicating_it() {
    let mut order = LruOrder::with_capacity(4);
    for key in ["a", "b", "c"] {
        order.push_back(key.into());
    }
    order.touch("a");
    assert_eq!(keys(&order), ["b", "c", "a"]);
    order.push_back("b".into());
    assert_eq!(keys(&order), ["c", "a", "b"]);
    order.touch("b");
    assert_eq!(keys(&order), ["c", "a", "b"]);
    assert_eq!(order.len(), 3);
}

#[test]
fn remove_works_at_the_front_middle_and_back() {
    let mut order = LruOrder::with_capacity(4);
    for key in ["a", "b", "c", "d"] {
        order.push_back(key.into());
    }
    assert!(order.remove("b"));
    assert!(order.remove("a"));
    assert!(order.remove("d"));
    assert!(!order.remove("d"));
    assert_eq!(keys(&order), ["c"]);
    assert!(order.remove("c"));
    assert_eq!(order.pop_front(), None);
    assert_eq!(order.len(), 0);
}

#[test]
fn freed_slots_are_reused() {
    let mut order = LruOrder::with_capacity(2);
    for round in 0..1000 {
        order.push_back(format!("k{round}"));
        if order.len() > 2 {
            order.pop_front();
        }
    }
    assert!(order.slots.len() <= 3, "slots grew to {}", order.slots.len());
    assert_eq!(keys(&order), ["k998", "k999"]);
}

#[test]
fn clear_empties_everything() {
    let mut order = LruOrder::with_capacity(2);
    order.push_back("a".into());
    order.push_back("b".into());
    order.clear();
    assert_eq!(order.len(), 0);
    assert_eq!(order.pop_front(), None);
    order.push_back("c".into());
    assert_eq!(keys(&order), ["c"]);
}

/// Random operations must leave the same order as the old queue would.
#[test]
fn matches_the_linear_search_queue_on_random_operations() {
    let mut seed: u64 = 0x5eed;
    let mut next = move || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (seed >> 33) as usize
    };
    let mut order = LruOrder::with_capacity(16);
    let mut reference: VecDeque<String> = VecDeque::new();

    for step in 0..20_000 {
        let key = format!("k{}", next() % 24);
        match next() % 5 {
            0 | 1 => {
                reference_remove(&mut reference, &key);
                reference.push_back(key.clone());
                order.push_back(key);
            }
            2 => {
                reference_remove(&mut reference, &key);
                reference.push_back(key.clone());
                order.touch(&key);
            }
            3 => assert_eq!(
                order.remove(&key),
                reference_remove(&mut reference, &key),
                "step {step}"
            ),
            _ => assert_eq!(order.pop_front(), reference.pop_front(), "step {step}"),
        }
        assert!(order.iter().eq(reference.iter()), "step {step}");
        assert_eq!(order.len(), reference.len(), "step {step}");
    }
}
