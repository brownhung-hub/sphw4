/*
 * tpool.c - Shisa's Ramen Shop (SP 2026 HW4)
 *
 * Implement the thread pool described in the spec.
 * Read the Requirements (R1-R12) and Implementation Constraints (C1-C8)
 * carefully before you start.
 *
 * This starter only compiles: tpool_init() returns NULL and the other three
 * functions abort(). Replace every function body below.
 */
#include "tpool.h"

#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>

/* Incomplete starter. Define struct tpool and implement all four APIs. */

/*
 * TODO: Frontend thread.
 * Splits each order into jobs (one soup job per order, one noodle job and
 * one topping job per bowl) and hands them to the workers. It never calls a
 * kitchen function. A suggested design: the frontend takes orders from an
 * order queue and pushes jobs into a job queue. Other organizations are
 * allowed as long as every requirement holds.
 */

/*
 * TODO: Worker threads.
 * Repeatedly take a job (e.g. from the job queue) and run it. The worker that
 * completes the last missing ingredient of a bowl makes sure the bowl gets
 * served. Idle threads must sleep on a condition variable (C4), and a
 * worker never blocks waiting for soup (C5).
 */
static void enqueue_job_locked(struct tpool *pool, JobType type, OrderState *os, int bowl_id) {
    Job *job = malloc(sizeof(Job));
    if (!job) return;

    job->type = type;
    job->os = os;
    job->bowl_id = bowl_id;
    job->next = NULL;

    if (pool->job_tail) {
        pool->job_tail->next = job;
    } else {
        pool->job_head = job;
    }
    pool->job_tail = job;
}

static void *frontend_loop(void *arg) {
    struct tpool *pool = (struct tpool *)arg;
    while (1) {
        pthread_mutex_lock(&pool->lock);
        while (pool->order_head == NULL && !pool->shutdown) {
            pthread_cond_wait(&pool->order_cv, &pool->lock);
        }
        if (pool->order_head == NULL && pool->shutdown) {
            pthread_mutex_unlock(&pool->lock);
            break;
        }

        OrderState *os = pool->order_head;
        pool->order_head = os->next;
        if (pool->order_head == NULL) {
            pool->order_tail = NULL;
        }
        os->next = NULL;

        enqueue_job_locked(pool, JOB_SOUP, os, -1);
        for (int i = 0; i < os->raw_order->num_bowls; i++) {
            enqueue_job_locked(pool, JOB_NOODLE, os, i);
            enqueue_job_locked(pool, JOB_TOPPING, os, i);
        }

        pthread_cond_broadcast(&pool->job_cv);
        pthread_mutex_unlock(&pool->lock);
    }

    return NULL;
}

static void *worker_loop(void *arg) {
    struct tpool *pool = (struct tpool *)arg;

    while (1) {
        pthread_mutex_lock(&pool->lock);
        while (pool->job_head == NULL && !pool->shutdown) {
            pthread_cond_wait(&pool->job_cv, &pool->lock);
        }
        if (pool->job_head == NULL && pool->shutdown) {
            pthread_mutex_unlock(&pool->lock);
            break;
        }

        Job *job = pool->job_head;
        pool->job_head = job->next;
        if (pool->job_head == NULL) {
            pool->job_tail = NULL;
        }
        pthread_mutex_unlock(&pool->lock);

        OrderState *os = job->os;
        Order *raw = os->raw_order;
        int bowl_id = job->bowl_id;
        JobType type = job->type;
        free(job);
        
        Soup soup_val = 0;
        Noodle noodle_val = 0;
        Topping topping_val = 0;

        if (type == JOB_SOUP) {
            soup_val = brew_soup(raw);
        } else if (type == JOB_NOODLE) {
            noodle_val = cook_noodle(raw, bowl_id);
        } else {
            topping_val = cut_topping(raw, bowl_id);
        }

        int n = raw->num_bowls;
        int *ready_bowls = malloc(sizeof(int) * (size_t)n);
        int ready_count = 0;

        pthread_mutex_lock(&pool->lock);
        if (type == JOB_SOUP) {
            os->soup = soup_val;
            os->soup_ready = true;
            for (int i = 0; i < n; i++) {
                BowlState *b = &os->bowls[i];
                if (b->noodle_ready && b->topping_ready && !b->claimed) {
                    b->claimed = true;
                    ready_bowls[ready_count++] = i;
                }
            }
        } else if (type == JOB_NOODLE) {
            BowlState *b = &os->bowls[bowl_id];
            b->noodle = noodle_val;
            b->noodle_ready = true;
            if (os->soup_ready && b->topping_ready && !b->claimed) {
                b->claimed = true;
                ready_bowls[ready_count++] = bowl_id;
            }
        } else {
            BowlState *b = &os->bowls[bowl_id];
            b->topping = topping_val;
            b->topping_ready = true;
            if (os->soup_ready && b->noodle_ready && !b->claimed) {
                b->claimed = true;
                ready_bowls[ready_count++] = bowl_id;
            }
        }
        Soup shared_soup = os->soup;
        pthread_mutex_unlock(&pool->lock);

        
        for (int i = 0; i < ready_count; i++) {
            int id = ready_bowls[i];
            BowlState *b = &os->bowls[id];
            serve(raw, id, b->noodle, shared_soup, b->topping);

            pthread_mutex_lock(&pool->lock);
            os->bowls_left--;
            if (os->bowls_left == 0) {
                free(os->bowls);
                free(os);
                pool->unfinished_orders--;
                if (pool->unfinished_orders == 0) {
                    pthread_cond_signal(&pool->sync_cv);
                }
            }
            pthread_mutex_unlock(&pool->lock);
        }
        free(ready_bowls);
    }

    return NULL;
}

struct tpool *tpool_init(int num_threads)
{
    /*
     * TODO: Allocate and initialize the pool, then create exactly
     * 1 frontend thread and num_threads worker threads (C1).
     */
    struct tpool *pool = calloc(1, sizeof(struct tpool));
    if (!pool) return NULL;

    pool->num_threads = num_threads;
    pool->workers = malloc(sizeof(pthread_t) * (size_t)num_threads);
    if (!pool->workers) {
        free(pool);
        return NULL;
    }

    pthread_mutex_init(&pool->lock, NULL);
    pthread_cond_init(&pool->order_cv, NULL);
    pthread_cond_init(&pool->job_cv, NULL);
    pthread_cond_init(&pool->sync_cv, NULL);
    pool->unfinished_orders = 0;
    pool->shutdown = false;

    pthread_create(&pool->frontend, NULL, frontend_loop, pool);
    for (int i = 0; i < num_threads; i++) {
        pthread_create(&pool->workers[i], NULL, worker_loop, pool);
    }

    return pool;
    return NULL;
}

void tpool_order(struct tpool *pool, Order *order)
{
    /*
     * TODO: Hand the order to the frontend (R8). Do not wait for any
     * cooking or for a free worker; brief lock contention or memory
     * allocation is fine.
     * The pool only borrows the order: never free or modify it (C8).
     */
    OrderState *os = calloc(1, sizeof(OrderState));
    if (!os) return;
    os->raw_order = order;
    os->soup_ready = false;
    os->bowls_left = order->num_bowls;
    os->bowls = calloc((size_t)order->num_bowls, sizeof(BowlState));
    if (!os->bowls) {
        free(os);
        return;
    }
    pthread_mutex_lock(&pool->lock);
    if (pool->order_tail) {
        pool->order_tail->next = os;
    } else {
        pool->order_head = os;
    }
    pool->order_tail = os;
    pool->unfinished_orders++;
    pthread_cond_signal(&pool->order_cv);
    pthread_mutex_unlock(&pool->lock);
}

void tpool_synchronize(struct tpool *pool)
{
    /*
     * TODO: Block until every order accepted by this pool before this call
     * has been fully served (R9, R10). After it returns, the pool must not
     * touch those orders again (R11).
     * Remember: empty queues do not mean every order has been served.
     */
    if (!pool) return;

    pthread_mutex_lock(&pool->lock);
    while (pool->unfinished_orders > 0) {
        pthread_cond_wait(&pool->sync_cv, &pool->lock);
    }
    pthread_mutex_unlock(&pool->lock);
}

void tpool_destroy(struct tpool *pool)
{
    /*
     * TODO: Stop the pool. Before returning, make sure every thread of
     * this pool has terminated and its thread resources have been reclaimed
     * (joining is one common way), and that every resource the pool
     * allocated, including the pool itself, has been released (R12, C7).
     */
    if (!pool) return;

    pthread_mutex_lock(&pool->lock);
    pool->shutdown = true;
    pthread_cond_broadcast(&pool->order_cv);
    pthread_cond_broadcast(&pool->job_cv);
    pthread_mutex_unlock(&pool->lock);

    pthread_join(pool->frontend, NULL);
    for (int i = 0; i < pool->num_threads; i++) {
        pthread_join(pool->workers[i], NULL);
    }
    pthread_cond_destroy(&pool->sync_cv);
    pthread_cond_destroy(&pool->order_cv);
    pthread_cond_destroy(&pool->job_cv);
    pthread_mutex_destroy(&pool->lock);
    free(pool->workers);
    free(pool);
}
