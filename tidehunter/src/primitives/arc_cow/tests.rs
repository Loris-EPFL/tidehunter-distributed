use super::*;
use std::cell::RefCell;
use std::rc::Rc;

#[test]
fn arc_cow_test() {
    let mut arc_cow = ArcCow::<CloneCounter>::default();
    arc_cow.make_mut().1 = 15;
    assert_eq!(arc_cow.get(), (0, 15));
    arc_cow.make_mut();
    assert_eq!(arc_cow.get(), (0, 15));
    arc_cow.clone_shared(); // immediately drop the clone
    assert_eq!(arc_cow.get(), (0, 15));
    arc_cow.make_mut(); // still no clone, quietly migrate from shared to owned
    assert_eq!(arc_cow.get(), (0, 15));
    let cloned = arc_cow.clone_shared(); // keep the clone
    arc_cow.make_mut(); // make_mut now have to clone the value
    assert_eq!(arc_cow.get(), (1, 15));
    assert_eq!(cloned.get(), (1, 15));
    let clone_shared2 = arc_cow.clone_shared();
    // 'Cloned' is not getting cloned above, only the shared pointer
    assert_eq!(cloned.get(), (1, 15));
    assert_eq!(clone_shared2.get(), (1, 15));
}

#[derive(Default)]
struct CloneCounter(Rc<RefCell<usize>>, usize);

impl Clone for CloneCounter {
    fn clone(&self) -> Self {
        *self.0.borrow_mut() += 1;
        Self(self.0.clone(), self.1)
    }
}

impl CloneCounter {
    pub fn get(&self) -> (usize, usize) {
        (*self.0.borrow(), self.1)
    }
}
