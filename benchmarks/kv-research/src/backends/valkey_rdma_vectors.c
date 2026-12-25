/* libvalkey creates every completion queue on completion vector 0, so all of a
 * client's RDMA interrupts land on one core. Linked with
 * `--wrap=ibv_create_cq`, each new queue takes the device's next vector. */
#include <infiniband/verbs.h>
#include <stdatomic.h>

struct ibv_cq *__real_ibv_create_cq(struct ibv_context *context, int cqe, void *cq_context,
                                    struct ibv_comp_channel *channel, int comp_vector);

struct ibv_cq *__wrap_ibv_create_cq(struct ibv_context *context, int cqe, void *cq_context,
                                    struct ibv_comp_channel *channel, int comp_vector) {
    static atomic_uint next;
    if (context->num_comp_vectors > 0)
        comp_vector = (int)(atomic_fetch_add_explicit(&next, 1, memory_order_relaxed) %
                            (unsigned)context->num_comp_vectors);
    return __real_ibv_create_cq(context, cqe, cq_context, channel, comp_vector);
}
