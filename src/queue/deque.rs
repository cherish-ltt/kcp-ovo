//! KCP双向队列实现

use std::collections::VecDeque;

use super::segment::Segment;

/// KCP双向队列（对应 IQUEUEHEAD）
#[derive(Debug, Clone)]
pub struct KcpDeque {
    pub(crate) inner: VecDeque<Segment>,
    pub(crate) dirty: bool,
}

macro_rules! forward_dirty {
    ($($(#[$attr:meta])* $vis:vis fn $name:ident(&mut self $(, $arg:ident : $ty:ty)*) -> $ret:ty;)*) => {
        $(
            $(#[$attr])*
            #[inline]
            $vis fn $name(&mut self $(, $arg: $ty)*) -> $ret {
                self.dirty = true;
                self.inner.$name($($arg),*)
            }
        )*
    };
}

macro_rules! forward_clean {
    ($($vis:vis fn $name:ident(&self) -> $ret:ty;)*) => {
        $(
            #[inline]
            $vis fn $name(&self) -> $ret {
                self.inner.$name()
            }
        )*
    };
}

impl KcpDeque {
    /// 创建新的空队列
    #[inline]
    pub fn new() -> Self {
        Self { inner: VecDeque::new(), dirty: false }
    }

    forward_dirty! {
        /// 在队尾添加元素
        pub fn push_back(&mut self, seg: Segment) -> ();
        pub fn push_front(&mut self, seg: Segment) -> ();
        /// 从队头移除元素
        pub fn pop_front(&mut self) -> Option<Segment>;
        pub fn pop_back(&mut self) -> Option<Segment>;
        pub fn front_mut(&mut self) -> Option<&mut Segment>;
        pub fn back_mut(&mut self) -> Option<&mut Segment>;
        pub fn clear(&mut self) -> ();
        pub fn iter_mut(&mut self) -> std::collections::vec_deque::IterMut<'_, Segment>;
        pub fn get_mut(&mut self, index: usize) -> Option<&mut Segment>;
    }

    forward_clean! {
        pub fn front(&self) -> Option<&Segment>;
        pub fn back(&self) -> Option<&Segment>;
        pub fn is_empty(&self) -> bool;
        pub fn len(&self) -> usize;
        pub fn iter(&self) -> std::collections::vec_deque::Iter<'_, Segment>;
    }

    #[inline]
    pub fn retain<F>(&mut self, f: F)
    where
        F: FnMut(&Segment) -> bool,
    {
        self.dirty = true;
        self.inner.retain(f);
    }

    /// 一阶段空闲缩容：队列已空且容量超过短突发缓冲阈值时收紧至 16。
    #[inline]
    pub(crate) fn shrink_stage1(&mut self) {
        if self.inner.is_empty() && self.inner.capacity() > 16 {
            self.shrink_stage1_cold();
        }
    }

    #[cold]
    #[inline(never)]
    fn shrink_stage1_cold(&mut self) {
        self.inner.shrink_to(16);
    }

    /// 二阶段空闲归零缩容：队列已空且仍持有堆容量时彻底释放回 0。
    #[inline]
    pub(crate) fn shrink_to_zero(&mut self) {
        if self.inner.is_empty() && self.inner.capacity() > 0 {
            self.shrink_to_zero_cold();
        }
    }

    #[cold]
    #[inline(never)]
    fn shrink_to_zero_cold(&mut self) {
        self.inner.shrink_to_fit();
    }
}

impl Default for KcpDeque {
    fn default() -> Self {
        Self::new()
    }
}

impl IntoIterator for KcpDeque {
    type Item = Segment;
    type IntoIter = std::collections::vec_deque::IntoIter<Segment>;

    fn into_iter(self) -> Self::IntoIter {
        self.inner.into_iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helper::KcpPacket;

    fn seg(payload: &[u8]) -> Segment {
        let mut raw = vec![1, 0, 0, 0, 81, 0, 1, 0];
        raw.extend_from_slice(&[0; 12]);
        raw.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        raw.extend_from_slice(payload);
        Segment::new(KcpPacket::from_bytes(&mut raw.as_slice()).unwrap())
    }

    #[test]
    fn test_deque_new() {
        let deque = KcpDeque::new();
        assert!(deque.is_empty());
    }

    #[test]
    fn test_push_back_pop_front() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        assert_eq!(deque.len(), 2);
        assert_eq!(deque.pop_front().unwrap().get_data(), &[1, 2, 3]);
        assert_eq!(deque.len(), 1);
    }

    #[test]
    fn test_push_front_pop_back() {
        let mut deque = KcpDeque::new();
        deque.push_front(seg(&[1, 2, 3]));
        assert_eq!(deque.pop_back().unwrap().get_data(), &[1, 2, 3]);
    }

    #[test]
    fn test_front_back() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        assert_eq!(deque.front().unwrap().get_data(), &[1, 2, 3]);
        assert_eq!(deque.back().unwrap().get_data(), &[4, 5, 6]);
    }

    #[test]
    fn test_clear() {
        let mut deque = KcpDeque::new();
        deque.push_back(seg(&[1, 2, 3]));
        deque.push_back(seg(&[4, 5, 6]));
        deque.clear();
        assert!(deque.is_empty());
    }

    #[test]
    fn test_iter() {
        let mut deque = KcpDeque::new();
        for _ in 0..3 {
            deque.push_back(seg(&[1, 2, 3]));
        }
        assert_eq!(deque.iter().filter(|s| s.get_data().len() == 3).count(), 3);
    }
}
