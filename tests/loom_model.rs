//! 动态 service 名额协议的 loom 模型.
//!
//! 这是锁协议模型，不是生产 Router 的直接 loom 复刻；生产代码仍使用 std/crossbeam/arc-swap.
//! 目标：在 reserve -> build -> publish/cancel 的并发交错下，动态名额不会超卖。

use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use loom::sync::{Arc, Mutex, RwLock};
use loom::thread;

const LIMIT: usize = 1;

/// 与 Router 动态创建关键字段同构的最小状态.
#[derive(Default)]
struct Model {
    build_gate: RwLock<()>,
    publish: Mutex<()>,
    reserved: Mutex<usize>,
    dynamic: Mutex<usize>,
}

impl Model {
    /// 预留名额，成功后再发布；失败时释放名额.
    fn try_build(&self) -> bool {
        let _gate = self.build_gate.read().unwrap();
        let _publish = self.publish.lock().unwrap();
        let mut reserved = self.reserved.lock().unwrap();
        let dynamic = self.dynamic.lock().unwrap();
        if dynamic.saturating_add(*reserved) >= LIMIT {
            return false;
        }
        *reserved = reserved.saturating_add(1);
        drop((dynamic, reserved));
        drop(_publish);

        // 模拟构建耗时；其他线程可以尝试预留/发布.
        let _publish = self.publish.lock().unwrap();
        let mut reserved = self.reserved.lock().unwrap();
        *reserved = reserved.saturating_sub(1);
        drop(reserved);
        let mut dynamic = self.dynamic.lock().unwrap();
        *dynamic = dynamic.saturating_add(1);
        true
    }

    /// 关闭时等待所有构建结束.
    fn close(&self) {
        let _gate = self.build_gate.write().unwrap();
        let _publish = self.publish.lock().unwrap();
        assert!(*self.reserved.lock().unwrap() == 0);
    }
}

/// 两个并发构建在 limit=1 下最多成功一个，关闭时没有残留预留.
#[test]
fn reservation_protocol_never_oversells() {
    loom::model(|| {
        let model = Arc::new(Model::default());
        let a = Arc::clone(&model);
        let b = Arc::clone(&model);
        let first = thread::spawn(move || a.try_build());
        let second = thread::spawn(move || b.try_build());
        let first = first.join().unwrap();
        let second = second.join().unwrap();
        assert!(first || second, "at least one build must succeed");
        assert!(*model.dynamic.lock().unwrap() <= LIMIT);
        model.close();
    });
}

/// 生产者门模型：close 必须等到所有已进入临界区的生产者退出后才发布 Stop.
///
/// 参数：无；断言：close 返回时 `active == 0` 且 `stopped == true`；最多一条记录被接受.
#[test]
fn producer_gate_waits_for_active_producers_before_stop() {
    loom::model(|| {
        let closed = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let stopped = Arc::new(AtomicBool::new(false));
        let accepted = Arc::new(AtomicUsize::new(0));

        let producer_closed = Arc::clone(&closed);
        let producer_active = Arc::clone(&active);
        let producer_accepted = Arc::clone(&accepted);
        let producer = thread::spawn(move || {
            // 与 begin_produce 相同：先进入临界区，再读 closed.
            producer_active.fetch_add(1, Ordering::SeqCst);
            if !producer_closed.load(Ordering::SeqCst) {
                producer_accepted.fetch_add(1, Ordering::SeqCst);
            }
            producer_active.fetch_sub(1, Ordering::SeqCst);
        });

        let closer_closed = Arc::clone(&closed);
        let closer_active = Arc::clone(&active);
        let closer_stopped = Arc::clone(&stopped);
        let closer = thread::spawn(move || {
            closer_closed.store(true, Ordering::SeqCst);
            while closer_active.load(Ordering::SeqCst) != 0 {
                thread::yield_now();
            }
            closer_stopped.store(true, Ordering::SeqCst);
        });

        producer.join().unwrap();
        closer.join().unwrap();
        assert!(stopped.load(Ordering::SeqCst));
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert!(accepted.load(Ordering::SeqCst) <= 1);
    });
}

/// 预算租约模型：预留成功后要么由 writer 归还，要么在发送失败时由守卫归还.
///
/// 参数：无；断言：所有交错结束后预算为 0.
#[test]
fn queue_budget_lease_balances_after_send() {
    loom::model(|| {
        let budget = Arc::new(AtomicUsize::new(0));
        let (tx, rx) = loom::sync::mpsc::channel::<usize>();

        let producer_budget = Arc::clone(&budget);
        let producer = thread::spawn(move || {
            if producer_budget
                .compare_exchange(0, 3, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                // 成功入队：预算所有权交给 writer，由 writer 在处理完后归还.
                tx.send(3).expect("model receiver alive");
            }
        });

        let consumer_budget = Arc::clone(&budget);
        let consumer = thread::spawn(move || {
            if let Ok(cost) = rx.recv() {
                consumer_budget.fetch_sub(cost, Ordering::SeqCst);
            }
        });

        producer.join().unwrap();
        consumer.join().unwrap();
        assert_eq!(budget.load(Ordering::SeqCst), 0);
    });
}

/// 预算租约模型：发送失败时队列守卫必须归还预留.
///
/// 参数：无；断言：发送失败路径结束后预算回到 0.
/// 不建模 mpsc 的断开语义（loom 的 channel 会检测残留消息）；这里只验证预留/归还配对.
#[test]
fn queue_budget_lease_balances_after_send_failure() {
    loom::model(|| {
        let budget = Arc::new(AtomicUsize::new(0));
        let producer_budget = Arc::clone(&budget);
        let producer = thread::spawn(move || {
            if producer_budget
                .compare_exchange(0, 3, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                // 等价于 channel 断开后 QueueLease 在 Drop 中归还.
                producer_budget.fetch_sub(3, Ordering::SeqCst);
            }
        });
        producer.join().unwrap();
        assert_eq!(budget.load(Ordering::SeqCst), 0);
    });
}

/// pending_close 模型：队列满暂存的 sink 在 writer 排空或最终收尾时不会丢失.
///
/// 参数：无；断言：消费计数加最终残留等于压入数量 1.
#[test]
fn pending_close_is_not_lost_between_full_queue_and_drain() {
    loom::model(|| {
        let pending = Arc::new(Mutex::new(Vec::<u8>::new()));
        let drained = Arc::new(AtomicUsize::new(0));
        let alive = Arc::new(AtomicBool::new(true));

        let producer_pending = Arc::clone(&pending);
        let producer_alive = Arc::clone(&alive);
        let producer = thread::spawn(move || {
            let mut list = producer_pending.lock().unwrap();
            if producer_alive.load(Ordering::SeqCst) {
                list.push(1);
            }
        });

        let drainer_pending = Arc::clone(&pending);
        let drainer_drained = Arc::clone(&drained);
        let drainer = thread::spawn(move || {
            let mut list = drainer_pending.lock().unwrap();
            drainer_drained.fetch_add(list.len(), Ordering::SeqCst);
            list.clear();
        });

        producer.join().unwrap();
        drainer.join().unwrap();
        // writer 退出前的最终 drain.
        alive.store(false, Ordering::SeqCst);
        let mut list = pending.lock().unwrap();
        drained.fetch_add(list.len(), Ordering::SeqCst);
        list.clear();
        assert_eq!(drained.load(Ordering::SeqCst), 1);
    });
}
