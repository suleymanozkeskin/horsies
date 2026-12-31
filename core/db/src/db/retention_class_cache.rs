//! The retention class rows that a pool has read.
//!
//! A class row never changes after it is written (the width of its leaves is
//! fixed when the class is written, and nothing updates or deletes a class),
//! so a pool reads each class once. A failover can lose a row; its id then
//! goes to no other class, except among the periods above 16,000 days
//! (`RetentionClassDeclaration::id_of_a_new_class`). A pool belongs to one database, so its
//! cache holds the classes of that database only.
//!
//! The cache answers a read of classes by id. It answers a read of the
//! classes of a family only after one full read of the family; a class that
//! is written later is not in that list, so a caller that finds nothing in
//! the list reads the family again before it concludes that nothing exists.
//!
//! The cache also holds the forever classes that the pool found open: their
//! partitions are never detached, so an open class stays open. It does not
//! hold a class that was not open, because the next coverage pass opens it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

use perennial_core_model::core::declarations::RetentionFamily;

/// Retention class partition geometry loaded from `perennial_retention_classes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionClassMeta {
    Forever,
    Period { leaf_days: u16 },
}

impl RetentionClassMeta {
    /// The stored `kind` of the class (`perennial_retention_classes.kind`). Pure.
    pub const fn kind_code(self) -> i16 {
        match self {
            Self::Period { .. } => 1,
            Self::Forever => 2,
        }
    }
}

/// One retention class: its family and the geometry of its leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CachedClass {
    pub family: RetentionFamily,
    pub meta: RetentionClassMeta,
}

#[derive(Debug, Default)]
struct Classes {
    by_id: BTreeMap<i16, CachedClass>,
    /// The families (by code) that one full read listed.
    listed_families: BTreeSet<i16>,
    /// The forever classes that a read found open.
    open_forever: BTreeSet<i16>,
    /// The class that held the last ended run that a read found, for each task by name.
    /// It gives the order of a search only: a run of the task can be in another class.
    class_of_task: HashMap<Box<str>, i16>,
}

/// The classes that a pool has read.
#[derive(Debug, Default)]
pub struct RetentionClassCache {
    classes: Mutex<Classes>,
}

impl RetentionClassCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, Classes> {
        self.classes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `class_id` is a known class of `family` whose rows are ready to
    /// accept writes, returning `Some(true)` for a period class (has id ranges),
    /// `Some(false)` for a forever class already found open, or `None` when the
    /// class is unknown, belongs to another family, or is a forever class not
    /// yet found open. Takes one lock and allocates nothing.
    pub fn class_has_ranges(&self, family: RetentionFamily, class_id: i16) -> Option<bool> {
        let classes = self.lock();
        Self::has_ranges_locked(&classes, family, class_id)
    }

    /// Batch version of [`Self::class_has_ranges`] under a single lock with no
    /// intermediate sets or maps.
    pub fn classes_have_ranges(
        &self,
        family: RetentionFamily,
        class_ids: impl ExactSizeIterator<Item = i16>,
    ) -> Option<Vec<bool>> {
        let classes = self.lock();
        let mut flags = Vec::with_capacity(class_ids.len());
        for class_id in class_ids {
            flags.push(Self::has_ranges_locked(&classes, family, class_id)?);
        }
        Some(flags)
    }

    fn has_ranges_locked(
        classes: &Classes,
        family: RetentionFamily,
        class_id: i16,
    ) -> Option<bool> {
        let class = classes.by_id.get(&class_id)?;
        if class.family != family {
            return None;
        }
        if class.meta.kind_code() == 2 {
            classes.open_forever.contains(&class_id).then_some(false)
        } else {
            Some(true)
        }
    }

    /// The classes of `ids` that the cache holds, and the ids that it does
    /// not hold.
    pub fn find(&self, ids: &[i16]) -> (HashMap<i16, CachedClass>, Vec<i16>) {
        let classes = self.lock();
        let mut found = HashMap::with_capacity(ids.len());
        let mut missing = Vec::new();
        for &id in ids {
            match classes.by_id.get(&id) {
                Some(class) => {
                    found.insert(id, *class);
                }
                None => missing.push(id),
            }
        }
        (found, missing)
    }

    /// Keeps `read`, classes that a read found.
    pub fn remember(&self, read: &[(i16, CachedClass)]) {
        let mut classes = self.lock();
        for &(id, class) in read {
            classes.by_id.insert(id, class);
        }
    }

    /// Keeps `read`, every class of `family` that a read found.
    pub fn remember_family(&self, family: RetentionFamily, read: &[(i16, CachedClass)]) {
        let mut classes = self.lock();
        for &(id, class) in read {
            classes.by_id.insert(id, class);
        }
        classes.listed_families.insert(family.as_i16());
    }

    /// The classes among `classes`, forever classes, that no read of the pool
    /// has found open yet, in ascending id order.
    pub fn not_found_open(&self, classes: &BTreeSet<i16>) -> Vec<i16> {
        let known = self.lock();
        classes.difference(&known.open_forever).copied().collect()
    }

    /// Keeps `open`, forever classes that a read found open.
    pub fn remember_open(&self, open: &BTreeSet<i16>) {
        self.lock().open_forever.extend(open);
    }

    /// Puts the class that held the last ended run of the task `name` in front of
    /// `classes`. The other classes keep their order. Changes nothing for a task that the
    /// cache does not know.
    pub fn put_class_of_task_first(&self, name: &str, classes: &mut [(i16, RetentionClassMeta)]) {
        let Some(likely) = self.lock().class_of_task.get(name).copied() else {
            return;
        };
        if let Some(at) = classes.iter().position(|(id, _)| *id == likely) {
            classes[..=at].rotate_right(1);
        }
    }

    /// Keeps `class_id` as the class that held an ended run of the registered task `name`.
    /// So the names are bounded by the registry.
    pub fn remember_class_of_task(&self, name: &str, class_id: i16) {
        let mut classes = self.lock();
        match classes.class_of_task.get_mut(name) {
            Some(known) => *known = class_id,
            None => {
                let _new = classes.class_of_task.insert(name.into(), class_id);
            }
        }
    }

    /// The classes of `family`, when one full read of the family listed them: the classes
    /// with a period in ascending id order, then the forever class. A search for a run
    /// goes through them in this order, and few runs are kept forever.
    pub fn family(&self, family: RetentionFamily) -> Option<Vec<(i16, CachedClass)>> {
        let classes = self.lock();
        if !classes.listed_families.contains(&family.as_i16()) {
            return None;
        }
        let mut listed: Vec<(i16, CachedClass)> = classes
            .by_id
            .iter()
            .filter(|(_, class)| class.family == family)
            .map(|(&id, &class)| (id, class))
            .collect();
        listed.sort_by_key(|(_, class)| class.meta.kind_code());
        Some(listed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class(family: RetentionFamily, leaf_days: u16) -> CachedClass {
        CachedClass {
            family,
            meta: RetentionClassMeta::Period { leaf_days },
        }
    }

    const FOREVER_TASKS: CachedClass = CachedClass {
        family: RetentionFamily::Task,
        meta: RetentionClassMeta::Forever,
    };

    #[test]
    fn the_class_of_the_last_ended_run_of_a_task_is_first_and_the_others_keep_their_order() {
        let cache = RetentionClassCache::default();
        let order = |name: &str| {
            let meta = RetentionClassMeta::Period { leaf_days: 1 };
            let mut classes = [3, 5, 7, 1].map(|id| (id, meta));
            cache.put_class_of_task_first(name, &mut classes);
            classes.map(|(id, _)| id)
        };
        assert_eq!(order("pay"), [3, 5, 7, 1], "no run of the task was read");
        cache.remember_class_of_task("pay", 5);
        cache.remember_class_of_task("pay", 7);
        assert_eq!(order("pay"), [7, 3, 5, 1]);
        assert_eq!(order("mail"), [3, 5, 7, 1], "another task");
        cache.remember_class_of_task("pay", 9);
        assert_eq!(
            order("pay"),
            [3, 5, 7, 1],
            "a class that is not in the list"
        );
    }

    #[test]
    fn a_class_is_found_by_id_after_it_is_remembered_and_not_before() {
        let cache = RetentionClassCache::default();
        let (found, missing) = cache.find(&[1, 2]);
        assert!(found.is_empty());
        assert_eq!(missing, vec![1, 2]);
        cache.remember(&[(1, class(RetentionFamily::Task, 1))]);
        let (found, missing) = cache.find(&[1, 2]);
        assert_eq!(found.len(), 1);
        assert_eq!(missing, vec![2]);
    }

    #[test]
    fn a_family_is_listed_only_after_one_full_read_of_the_family() {
        let cache = RetentionClassCache::default();
        cache.remember(&[(3, class(RetentionFamily::Task, 1))]);
        assert_eq!(
            cache.family(RetentionFamily::Task),
            None,
            "a class read by id is not a listing of its family"
        );
        cache.remember_family(
            RetentionFamily::Task,
            &[
                (5, class(RetentionFamily::Task, 2)),
                (1, FOREVER_TASKS),
                (3, class(RetentionFamily::Task, 1)),
            ],
        );
        let listed = cache.family(RetentionFamily::Task).expect("listed");
        let ids: Vec<i16> = listed.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            ids,
            vec![3, 5, 1],
            "the periods in ascending order, then forever"
        );
        assert_eq!(cache.family(RetentionFamily::Workflow), None);
    }

    #[test]
    fn a_forever_class_is_asked_about_until_a_read_finds_it_open() {
        let cache = RetentionClassCache::default();
        let classes = BTreeSet::from([4, 7]);
        assert_eq!(cache.not_found_open(&classes), vec![4, 7]);
        cache.remember_open(&BTreeSet::from([4]));
        assert_eq!(cache.not_found_open(&classes), vec![7]);
        cache.remember_open(&BTreeSet::from([7]));
        assert!(cache.not_found_open(&classes).is_empty());
    }

    #[test]
    fn the_list_of_a_family_holds_only_the_classes_of_that_family() {
        let cache = RetentionClassCache::default();
        cache.remember(&[(2, class(RetentionFamily::Workflow, 1))]);
        cache.remember_family(
            RetentionFamily::Task,
            &[(1, class(RetentionFamily::Task, 1))],
        );
        let listed = cache.family(RetentionFamily::Task).expect("listed");
        assert_eq!(listed.len(), 1);
    }

    #[test]
    fn class_has_ranges_checks_family_kind_and_open_forever_in_one_lookup() {
        let cache = RetentionClassCache::default();
        let forever = CachedClass {
            family: RetentionFamily::Task,
            meta: RetentionClassMeta::Forever,
        };
        cache.remember(&[
            (1, class(RetentionFamily::Task, 1)),
            (2, forever),
            (3, class(RetentionFamily::Workflow, 1)),
        ]);

        assert_eq!(cache.class_has_ranges(RetentionFamily::Task, 1), Some(true));
        assert_eq!(
            cache.class_has_ranges(RetentionFamily::Workflow, 1),
            None,
            "wrong family must return None"
        );
        assert_eq!(
            cache.class_has_ranges(RetentionFamily::Task, 2),
            None,
            "forever class not yet known open must return None"
        );
        cache.remember_open(&BTreeSet::from([2]));
        assert_eq!(
            cache.class_has_ranges(RetentionFamily::Task, 2),
            Some(false),
            "open forever class has no id ranges"
        );
        assert_eq!(
            cache.class_has_ranges(RetentionFamily::Workflow, 3),
            Some(true)
        );
        assert_eq!(cache.class_has_ranges(RetentionFamily::Task, 99), None);
        assert_eq!(
            cache.classes_have_ranges(RetentionFamily::Task, [1, 2, 1].into_iter()),
            Some(vec![true, false, true])
        );
        assert_eq!(
            cache.classes_have_ranges(RetentionFamily::Task, [1, 99].into_iter()),
            None
        );
    }
}
