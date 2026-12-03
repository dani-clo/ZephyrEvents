#pragma once
#include <cstdlib>
#include <cstring>
#include <cstddef>
#include <deque>
#include <vector>
#include <mutex>
#define K_FOREVER -1
#define CONFIG_SYSTEM_WORKQUEUE_PRIORITY -1
#define K_NO_WAIT 0
#define K_MSEC(x) (x)
#define K_PRIO_PREEMPT(x) (x)
#define K_WORK_RUNNING 1
#define K_THREAD_STACK_ARRAY_DEFINE(n,c,s) char n[c][s]
#define K_THREAD_STACK_SIZEOF(x) sizeof(x)
#define CONTAINER_OF(p,t,m) ((t*)((char*)(p)-offsetof(t,m)))
struct k_mutex { std::recursive_mutex m; };
inline void k_mutex_init(k_mutex*){}
inline int k_mutex_lock(k_mutex* m,int){m->m.lock(); return 0;}
inline int k_mutex_unlock(k_mutex* m){m->m.unlock(); return 0;}
struct k_work {void (*handler)(k_work*); int busy = 0;};
struct k_work_delayable {k_work work;};
struct k_work_q {};
inline k_work_q k_sys_work_q;
inline std::deque<k_work*> jobs;
inline void k_work_init(k_work*w,void (*h)(k_work*)){w->handler=h;}
inline void k_work_init_delayable(k_work_delayable*w,void (*h)(k_work*)){w->work.handler=h;}
inline k_work_delayable* k_work_delayable_from_work(k_work*w){return (k_work_delayable*)w;}
inline int k_work_cancel_delayable(k_work_delayable*){return 0;}
inline int k_work_schedule_for_queue(k_work_q*,k_work_delayable*,int){return 1;}
inline int k_work_reschedule_for_queue(k_work_q*,k_work_delayable*,int){return 1;}
inline int k_work_cancel(k_work*w){return w->busy;}
inline int k_work_submit_to_queue(k_work_q*,k_work*w){w->busy=2;jobs.push_back(w); return 1;}
inline void k_work_queue_start(k_work_q*,char*,size_t,int,void*){}
inline void* k_work_queue_thread_get(k_work_q*){return nullptr;}
inline void* k_current_get(){return nullptr;}
inline int k_thread_priority_get(void*){return 1;}
inline void k_thread_priority_set(void*,int){}
inline long long k_uptime_get(){return 1;}
inline bool k_is_in_isr(){return false;}
inline void k_yield(){}
inline void* k_malloc(size_t n){return malloc(n);}
inline void k_free(void*p){free(p);}
struct k_msgq {size_t size,capacity; std::deque<std::vector<char>> q;};
inline void k_msgq_init(k_msgq*q,char*,size_t s,size_t c){q->size=s;q->capacity=c;q->q.clear();}
inline int k_msgq_get(k_msgq*q,void*p,int){if(q->q.empty())return -1;memcpy(p,q->q.front().data(),q->size);q->q.pop_front();return 0;}
inline int k_msgq_put(k_msgq*q,const void*p,int){if(q->q.size()>=q->capacity)return -1;q->q.emplace_back((const char*)p,(const char*)p+q->size);return 0;}
