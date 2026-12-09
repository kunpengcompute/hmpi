/* -*- Mode: C; c-basic-offset:4 ; indent-tabs-mode:nil -*- */
/*
 * Copyright (c) 2022-2024 Huawei Technologies Co., Ltd.
 *                         All rights reserved.
 * COPYRIGHT$
 *
 * Additional copyrights may follow
 *
 * HEADER$
 */
#include "coll_ucg.h"
#include "coll_ucg_debug.h"
#include "coll_ucg_dt.h"
#include "coll_ucg_request.h"

#include "ompi/mca/coll/base/coll_base_functions.h"
#include "ompi/mca/pml/pml.h"
#include "ompi/mca/pml/ucx/pml_ucx.h"
#include "opal/util/argv.h"
#include "ompi/mca/topo/base/base.h"
#include "ompi/mca/coll/base/coll_base_topo.h"
#include "ompi/request/request_default.h"

/* Ensure coll ucg can be dlopened if global var "ompi_pml_ucx" is not existed*/
mca_pml_ucx_module_t ompi_pml_ucx __attribute__((weak));

#define MCA_COLL_UCG_SET_HANDLER(_api)                   \
    if (mca_coll_ucg_is_api_enable(#_api)) {             \
        module->super.coll_##_api = mca_coll_ucg_##_api; \
    }

#define MCA_COLL_UCG_SET_CACHE_HANDLER(_api)                     \
    if (mca_coll_ucg_is_api_enable(#_api)) {                     \
        module->super.coll_##_api = mca_coll_ucg_##_api##_cache; \
    }

#define MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(_api)                                             \
    if (mca_coll_ucg_is_api_enable(#_api)) {                                                       \
        if (mca_coll_ucg_component.max_rcache_size > 0 && mca_check_ucg_fun_cache_enable(#_api)) { \
            module->super.coll_##_api = mca_coll_ucg_##_api##_cache;                               \
        } else {                                                                                   \
            module->super.coll_##_api = mca_coll_ucg_##_api;                                       \
        }                                                                                          \
    }

#define MCA_COLL_UCG_SAVE_FALLBACK(_api)                                           \
    do {                                                                           \
        ucg_module->previous_##_api = comm->c_coll->coll_##_api;                   \
        ucg_module->previous_##_api##_module = comm->c_coll->coll_##_api##_module; \
        if (!comm->c_coll->coll_##_api || !comm->c_coll->coll_##_api##_module) {   \
            return OMPI_ERROR;                                                     \
        }                                                                          \
        OBJ_RETAIN(ucg_module->previous_##_api##_module);                          \
    } while (0)

#define MCA_COLL_UCG_FREE_FALLBACK(_api)                   \
    if (NULL != ucg_module->previous_##_api##_module) {    \
        OBJ_RELEASE(ucg_module->previous_##_api##_module); \
    }

static int mca_coll_ucg_comm_neighbors_count(ompi_communicator_t *comm, int *in_deg, int *out_deg)
{
    int ret = OMPI_SUCCESS;
    if (OMPI_COMM_IS_CART(comm)) {
        const int ndims = comm->c_topo->mtc.cart->ndims;
        *in_deg = 2 * ndims;
        *out_deg = 2 * ndims;
    } else if (OMPI_COMM_IS_GRAPH(comm)) {
        int rank = ompi_comm_rank(comm);
        int count = 0;
        ret = mca_topo_base_graph_neighbors_count(comm, rank, &count);
        *in_deg = count;
        *out_deg = count;
    } else if (OMPI_COMM_IS_DIST_GRAPH(comm)) {
        /* graph */
        *in_deg = comm->c_topo->mtc.dist_graph->indegree;
        *out_deg = comm->c_topo->mtc.dist_graph->outdegree;
    } else {
        UCG_DEBUG("unsupported communicator topology type");
        return OMPI_ERR_BAD_PARAM;
    }
    return ret;
}

static int mca_coll_ucg_comm_neighbors(ompi_communicator_t *comm, int **sources, int *src_cnt, int **dests,
                                       int *dst_cnt)
{
    int in_deg = 0;
    int out_deg = 0;
    int ret;
    *sources = NULL;
    *dests = NULL;
    *src_cnt = 0;
    *dst_cnt = 0;
    ret = mca_coll_ucg_comm_neighbors_count(comm, &in_deg, &out_deg);
    if (ret != OMPI_SUCCESS) {
        goto cleanup;
    }
    *src_cnt = in_deg;
    *dst_cnt = out_deg;
    if (in_deg > 0) {
        *sources = (int *)malloc((size_t)in_deg * sizeof(**sources));
        if (*sources == NULL) {
            ret = OMPI_ERR_OUT_OF_RESOURCE;
            goto cleanup;
        }
    }
    if (out_deg > 0) {
        *dests = (int *)malloc((size_t)out_deg * sizeof(**dests));
        if (*dests == NULL) {
            ret = OMPI_ERR_OUT_OF_RESOURCE;
            goto cleanup;
        }
    }
    if (OMPI_COMM_IS_CART(comm)) {
        if (in_deg != out_deg) {
            UCG_DEBUG("cartesian communicator with asymmetric degrees");
            ret = OMPI_ERR_BAD_PARAM;
            goto cleanup;
        }
        const int ndims = comm->c_topo->mtc.cart->ndims;
        int idx = 0;
        for (int dim = 0; dim < ndims; ++dim) {
            int right_peer = MPI_PROC_NULL;
            int left_peer = MPI_PROC_NULL;
            ret = mca_topo_base_cart_shift(comm, dim, 1, &right_peer, &left_peer);
            if (ret != OMPI_SUCCESS)
                goto cleanup;
            (*sources)[idx] = right_peer;
            (*dests)[idx] = right_peer;
            ++idx;
            (*sources)[idx] = left_peer;
            (*dests)[idx] = left_peer;
            ++idx;
        }
    } else if (OMPI_COMM_IS_GRAPH(comm)) {
        ret = mca_topo_base_graph_neighbors(comm, ompi_comm_rank(comm), in_deg, *sources);
        if (ret != OMPI_SUCCESS)
            goto cleanup;
        (void)memcpy(*dests, *sources, (size_t)in_deg * sizeof(**sources));
    } else if (OMPI_COMM_IS_DIST_GRAPH(comm)) {
        ret =
            mca_topo_base_dist_graph_neighbors(comm, in_deg, *sources, MPI_UNWEIGHTED, out_deg, *dests, MPI_UNWEIGHTED);
        if (ret != OMPI_SUCCESS)
            goto cleanup;
    } else {
        UCG_DEBUG("unexpected topology after count check");
        ret = OMPI_ERR_BAD_PARAM;
        goto cleanup;
    }
cleanup:
    if (ret != OMPI_SUCCESS) {
        free(*sources);
        free(*dests);
        *sources = NULL;
        *dests = NULL;
        *src_cnt = 0;
        *dst_cnt = 0;
    }
    return ret;
}

static int mca_coll_ucg_progress(void)
{
    ucg_progress(mca_coll_ucg_component.ucg_context);
    return OMPI_SUCCESS;
}

static ucg_status_t mca_coll_ucg_resolved_func(void *group, int *indegree, int *outdegree, int **srcs, int **dsts,
                                               uint32_t *comm_type)
{
    ompi_communicator_t *comm = (ompi_communicator_t *)group;
    *comm_type = comm->c_flags;
    int res = mca_coll_ucg_comm_neighbors(comm, srcs, indegree, dsts, outdegree);
    return (res == OMPI_SUCCESS) ? UCG_OK : UCG_ERR_NO_RESOURCE;
}

static ucg_status_t mca_coll_ucg_oob_alltoallv(const void *sendbuf, void *recvbuf, int *sendcount, int *recvcount,
                                               int *sdispl, int *rdispl, void *group)
{
    int res = OMPI_SUCCESS;
    ompi_communicator_t *comm = (ompi_communicator_t *)group;
    int rank = ompi_comm_rank(comm);
    int size = ompi_comm_size(comm);
    ompi_request_t **reqs = malloc(2 * size * sizeof(ompi_request_t *));
    if (reqs == NULL) {
        OPAL_OUTPUT((ompi_coll_ucg_framework.framework_output, "%s:%4d\tError occurred %d, rank %2d", __FILE__,
                     __LINE__, OMPI_ERR_OUT_OF_RESOURCE, rank));
        return UCG_ERR_NO_RESOURCE;
    }
    int whether_finished = 0;
    int req_cnt = 0;
    for (int i = 0; i < size; i++) {
        if (rank == i) {
            if (recvcount[i] > 0)
                memcpy(recvbuf + rdispl[i], sendbuf + sdispl[i], sendcount[i]);
        } else {
            if (recvcount[i] > 0) {
                res = MCA_PML_CALL(irecv((char *)recvbuf + rdispl[i], recvcount[i], MPI_CHAR, i,
                                         MCA_COLL_BASE_TAG_ALLTOALLV, comm, &(reqs[req_cnt])));
                if (res != OMPI_SUCCESS) {
                    goto err_clean;
                }
                req_cnt++;
            }
            if (sendcount[i] > 0) {
                res = MCA_PML_CALL(isend((char *)sendbuf + sdispl[i], sendcount[i], MPI_CHAR, i,
                                         MCA_COLL_BASE_TAG_ALLTOALLV, MCA_PML_BASE_SEND_STANDARD, comm,
                                         &(reqs[req_cnt])));
                if (res != OMPI_SUCCESS) {
                    goto err_clean;
                }
                req_cnt++;
            }
        }
    }
    while (1) {
        res = ompi_request_default_test_all(req_cnt, reqs, &whether_finished, MPI_STATUS_IGNORE);
        if (whether_finished)
            break;
        if (res != OMPI_SUCCESS) {
            goto err_clean;
        }
    }
    free(reqs);
    return UCG_OK;

err_clean:
    OPAL_OUTPUT((ompi_coll_ucg_framework.framework_output, "%s:%4d\tError occurred %d, rank %2d", __FILE__, __LINE__,
                 res, rank));
    for (int k = 0; k < req_cnt; k++) {
        if (reqs[k] == MPI_REQUEST_NULL)
            continue;
        (void)ompi_request_cancel(reqs[k]);
        while (1) {
            res = ompi_request_default_test(&reqs[k], &whether_finished, MPI_STATUS_IGNORE);
            if (res != OMPI_SUCCESS || whether_finished)
                break;
        }
    }
    free(reqs);
    return UCG_ERR_NO_RESOURCE;
}

static ucg_status_t mca_coll_ucg_oob_allgather(const void *sendbuf, void *recvbuf, int count, void *group)
{
    int rc;
    ompi_communicator_t *comm = (ompi_communicator_t *)group;
    rc = ompi_coll_base_allgather_intra_bruck(sendbuf, count, MPI_CHAR, recvbuf, count, MPI_CHAR, comm, NULL);
    return (rc == OMPI_SUCCESS) ? UCG_OK : UCG_ERR_NO_RESOURCE;
}

static ucg_status_t mca_coll_ucg_oob_blocking_allgather(const void *sendbuf, void *recvbuf, int count, void *group)
{
    int rc, i;
    ompi_communicator_t *comm = (ompi_communicator_t *)group;
    int rank = ompi_comm_rank(comm);
    int size = ompi_comm_size(comm);

    if (rank == 0) {
        //gather all rank data to recvbuf
        for (i = 0; i < size; i++) {
            if (i == 0) {
                memcpy(recvbuf, sendbuf, count);
            } else {
                rc = MCA_PML_CALL(recv((char *)recvbuf + i * count, count, MPI_CHAR, i, MCA_COLL_BASE_TAG_ALLGATHER,
                                       comm, MPI_STATUS_IGNORE));
                if (rc != OMPI_SUCCESS) {
                    goto out;
                }
            }
        }

        //bcast recvbuf to all rank
        for (i = 1; i < size; i++) {
            rc = MCA_PML_CALL(send((char *)recvbuf, size * count, MPI_CHAR, i, MCA_COLL_BASE_TAG_ALLGATHER,
                                   MCA_PML_BASE_SEND_STANDARD, comm));
            if (rc != OMPI_SUCCESS) {
                goto out;
            }
        }
    } else {
        //send data to rank 0
        rc = MCA_PML_CALL(
            send((char *)sendbuf, count, MPI_CHAR, 0, MCA_COLL_BASE_TAG_ALLGATHER, MCA_PML_BASE_SEND_STANDARD, comm));
        if (rc != OMPI_SUCCESS) {
            goto out;
        }

        //recv gather data from rank 0
        rc = MCA_PML_CALL(
            recv((char *)recvbuf, size * count, MPI_CHAR, 0, MCA_COLL_BASE_TAG_ALLGATHER, comm, MPI_STATUS_IGNORE));
        if (rc != OMPI_SUCCESS) {
            goto out;
        }
    }

out:
    return (rc == OMPI_SUCCESS) ? UCG_OK : UCG_ERR_NO_RESOURCE;
}

static ucg_status_t mca_coll_ucg_get_proc_info(ucg_rank_t rank, ucg_proc_info_t **proc)
{
    int comm_size = ompi_process_info.num_procs;
    if (rank >= comm_size) {
        return UCG_ERR_INVALID_PARAM;
    }

    char rank_addr_identify[32] = {0};
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    const char *mca_type_name = cm->super.collm_version.mca_type_name;
    const char *mca_component_name = cm->super.collm_version.mca_component_name;
    uint32_t jobid = (uint32_t)ORTE_PROC_MY_NAME->jobid;
    uint32_t vpid = rank;
    sprintf(rank_addr_identify, "%s.%s.%u.%u", mca_type_name, mca_component_name, jobid, vpid);

    int rc;
    uint32_t proc_size;
    opal_process_name_t proc_name = {.vpid = rank, .jobid = OMPI_PROC_MY_NAME->jobid};
    OPAL_MODEX_RECV_STRING(rc, rank_addr_identify, &proc_name, (void **)proc, &proc_size);
    if (rc != OPAL_SUCCESS) {
        return UCG_ERR_NOT_FOUND;
    }
    return UCG_OK;
}

static int mca_coll_ucg_get_world_rank(void *arg, int rank)
{
    ompi_communicator_t *comm = (ompi_communicator_t *)arg;
    ompi_proc_t *proc = ompi_comm_peer_lookup(comm, rank);
    return ((ompi_process_name_t *)&proc->super.proc_name)->vpid;
}

/* mca_coll_ucg_fill_oob_group is used in ucg_init */
static void mca_coll_ucg_fill_oob_group(ucg_oob_group_t *oob_group)
{
    oob_group->myrank = ompi_process_info.my_name.vpid;
    oob_group->size = ompi_process_info.num_procs;
    oob_group->num_local_procs = ompi_process_info.num_local_peers + 1;
    return;
}

/* mca_coll_ucg_fill_group_oob_group is used in ucg_group_create.
 * If ompi_mpi_thread_multiple is true, ompi_sync_wait_mt will be nested
 * called which will cause the program hangs. */
static void mca_coll_ucg_fill_group_oob_group(ucg_oob_group_t *oob_group, ompi_communicator_t *comm)
{
    oob_group->allgather = ompi_mpi_thread_multiple ? mca_coll_ucg_oob_blocking_allgather : mca_coll_ucg_oob_allgather;
    oob_group->alltoallv = mca_coll_ucg_oob_alltoallv;
    oob_group->myrank = (ucg_rank_t)ompi_comm_rank(comm);
    oob_group->size = (uint32_t)ompi_comm_size(comm);
    oob_group->group = (void *)comm;
    return;
}

static void mca_coll_ucg_fill_rank_map(ucg_rank_map_t *rank_map, ompi_communicator_t *comm)
{
    rank_map->size = (uint32_t)ompi_comm_size(comm);
    if (comm == &ompi_mpi_comm_world.comm) {
        rank_map->type = UCG_RANK_MAP_TYPE_FULL;
    } else {
        rank_map->type = UCG_RANK_MAP_TYPE_CB;
        rank_map->cb.mapping = mca_coll_ucg_get_world_rank;
        rank_map->cb.arg = (void *)comm;
    }
    return;
}

static void mca_coll_ucg_fill_resolved_comm(ucg_resolved_comm_t *resolved_comm, ompi_communicator_t *comm)
{
    resolved_comm->group = (void *)comm;
    resolved_comm->resolved_func = mca_coll_ucg_resolved_func;
    return;
}

static void *mca_coll_ucg_get_ucp_ep(void *arg, void *oob_group, int rank)
{
    ompi_communicator_t *comm = (ompi_communicator_t *)oob_group;
    ompi_proc_t *proc = ompi_comm_peer_lookup(comm, rank);
    ucp_ep_h ep = proc->proc_endpoints[OMPI_PROC_ENDPOINT_TAG_PML];
    if (OPAL_LIKELY(ep != NULL)) {
        return (void *)ep;
    }

    const int nprocs = 1;
    int ret = MCA_PML_CALL(add_procs(&proc, nprocs));
    if (ret != OMPI_SUCCESS) {
        return NULL;
    }

    return (void *)ompi_comm_peer_lookup(comm, rank)->proc_endpoints[OMPI_PROC_ENDPOINT_TAG_PML];
}

static void *mca_coll_ucg_get_ucp_worker(void *arg)
{
    return (void *)ompi_pml_ucx.ucp_worker;
}

static void *mca_coll_ucg_get_ucp_context(void *arg)
{
    return (void *)ompi_pml_ucx.ucp_context;
}

static int mca_coll_ucg_init(void)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    ucg_status_t status;
    ucg_config_h config;

    ucg_global_params_t global_params = {.field_mask = UCG_GLOBAL_PARAMS_FIELD_OOB_RESOURCE,
                                         .oob_resource.get_ucp_ep = mca_coll_ucg_get_ucp_ep,
                                         .oob_resource.get_ucp_worker = mca_coll_ucg_get_ucp_worker,
                                         .oob_resource.get_ucp_context = mca_coll_ucg_get_ucp_context};

    status = ucg_global_init(&global_params);
    if (status != UCG_OK) {
        UCG_ERROR("UCG global init failed: %s", ucg_status_string(status));
        return OMPI_ERROR;
    }

    status = ucg_config_read(NULL, NULL, &config);
    if (status != UCG_OK) {
        UCG_ERROR("UCG config read failed: %s", ucg_status_string(status));
        ucg_global_cleanup();
        return OMPI_ERROR;
    }

    ucg_params_t params;
    params.field_mask = UCG_PARAMS_FIELD_OOB_GROUP | UCG_PARAMS_FIELD_THREAD_MODE | UCG_PARAMS_FIELD_PROC_INFO_CB;
    mca_coll_ucg_fill_oob_group(&params.oob_group);
    params.get_proc_info = mca_coll_ucg_get_proc_info;
    params.thread_mode = ompi_mpi_thread_multiple ? UCG_THREAD_MODE_MULTI : UCG_THREAD_MODE_SINGLE;
    status = ucg_init(&params, config, &cm->ucg_context);
    ucg_config_release(config);
    if (status != UCG_OK) {
        UCG_ERROR("UCG context init failed: %s", ucg_status_string(status));
        ucg_global_cleanup();
        return OMPI_ERROR;
    }
    return OMPI_SUCCESS;
}

static void mca_coll_ucg_cleanup(void)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    ucg_cleanup(cm->ucg_context);
    cm->ucg_context = NULL;
    ucg_global_cleanup();
    return;
}

int mca_coll_ucg_init_once()
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    if (cm->initialized) {
        return OMPI_SUCCESS;
    }

    int rc;
    rc = mca_coll_ucg_conv_pool_init();
    if (rc != OMPI_SUCCESS) {
        goto err;
    }

    rc = mca_coll_ucg_rpool_init();
    if (rc != OMPI_SUCCESS) {
        goto err_cleanup_conv_pool;
    }

    uint32_t size = ompi_process_info.num_procs;
    rc = mca_coll_ucg_subargs_pool_init(size);
    if (rc != OMPI_SUCCESS) {
        UCG_ERROR("Failed to init subargs mpool, %d", rc);
        goto err_cleanup_rpool;
    }

    if (ompi_mpi_thread_multiple) {
        UCG_DEBUG("rcache is non-thread-safe, disable it");
        cm->max_rcache_size = 0;
    }

    if (cm->max_rcache_size > 0) {
        UCG_DEBUG("max rcache size is %d", cm->max_rcache_size);
        rc = mca_coll_ucg_rcache_init(cm->max_rcache_size);
        if (rc != OMPI_SUCCESS) {
            goto err_cleanup_subargs_pool;
        }
    }

    char *disable_list = "gather,igather,gatherv,igatherv,scatter,iscatter";
    char *enable_list =
        "gather,igather,gatherv,igatherv,scatter,iscatter,scatterv,iscatterv,iallgatherv,neighbor_alltoallw_init";
    unsigned long long cpu_id;
    __asm__ volatile("mrs %0, MIDR_EL1" : "=r"(cpu_id));
    unsigned long long vendor = (cpu_id >> 0x18) & 0xFF;
    unsigned long long part_id = (cpu_id >> 0x4) & 0xFFF;
    if (!((vendor == 0x48) && (part_id == 0xD22))) {
        memset(cm->ucg_list, 0, sizeof(cm->ucg_list));
        if (cm->disable_coll != NULL) {
            size_t len = strlen(disable_list) + strlen(cm->disable_coll) + 1;
            char *disable_combine = (char *)malloc(len + 1);
            snprintf(disable_combine, len + 1, "%s,%s", cm->disable_coll, disable_list);
            UCG_DEBUG("Disable %s", disable_combine);
            cm->blacklist = opal_argv_split(disable_combine, ',');
            free(disable_combine);
        } else {
            cm->blacklist = opal_argv_split(disable_list, ',');
        }
    } else {
        memset(cm->ucg_list, -1, sizeof(cm->ucg_list));
        if (cm->enable_coll != NULL) {
            UCG_DEBUG("Enable %s", cm->enable_coll);
            cm->priority = 90;
            cm->whitelist = opal_argv_split(cm->enable_coll, ',');
        } else {
            if (orte_process_info.num_procs >= 8192) { // 8192=512*16
                cm->priority = 90;
                cm->whitelist = opal_argv_split(enable_list, ',');
            }
        }
        if (cm->disable_coll != NULL) {
            UCG_DEBUG("Disable %s", cm->disable_coll);
            cm->blacklist = opal_argv_split(cm->disable_coll, ',');
        }
    }

    mca_coll_ucg_npolls_init(cm->npolls);

    rc = mca_coll_ucg_init();
    if (rc != OMPI_SUCCESS) {
        goto err_free_blacklist;
    }

    /* everything is ready, register progress function. */
    if (cm->priority >= 90) {
        opal_progress_register(mca_coll_ucg_progress);
    }
    cm->initialized = true;
    return OMPI_SUCCESS;

err_free_blacklist:
    if (cm->blacklist != NULL) {
        opal_argv_free(cm->blacklist);
    }
    if (cm->max_rcache_size > 0) {
        mca_coll_ucg_rcache_cleanup();
    }
err_cleanup_subargs_pool:
    mca_coll_ucg_subargs_pool_cleanup();
err_cleanup_rpool:
    mca_coll_ucg_rpool_cleanup();
err_cleanup_conv_pool:
    mca_coll_ucg_conv_pool_cleanup();
err:
    return rc;
}

void mca_coll_ucg_cleanup_once(void)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    if (!cm->initialized) {
        return;
    }

    opal_progress_unregister(mca_coll_ucg_progress);
    mca_coll_ucg_type_cleanup();
    mca_coll_ucg_cleanup();
    if (cm->blacklist != NULL) {
        opal_argv_free(cm->blacklist);
    }
    if (cm->max_rcache_size > 0) {
        mca_coll_ucg_rcache_cleanup();
    }
    mca_coll_ucg_rpool_cleanup();
    mca_coll_ucg_conv_pool_cleanup();
    return;
}

static int mca_coll_ucg_save_fallback(mca_coll_ucg_module_t *ucg_module, ompi_communicator_t *comm)
{
    MCA_COLL_UCG_SAVE_FALLBACK(allreduce);
    MCA_COLL_UCG_SAVE_FALLBACK(bcast);
    MCA_COLL_UCG_SAVE_FALLBACK(barrier);
    MCA_COLL_UCG_SAVE_FALLBACK(alltoallv);
    MCA_COLL_UCG_SAVE_FALLBACK(scatter);
    MCA_COLL_UCG_SAVE_FALLBACK(scatterv);
    MCA_COLL_UCG_SAVE_FALLBACK(gather);
    MCA_COLL_UCG_SAVE_FALLBACK(gatherv);
    MCA_COLL_UCG_SAVE_FALLBACK(allgatherv);
    MCA_COLL_UCG_SAVE_FALLBACK(reduce_scatter);
    MCA_COLL_UCG_SAVE_FALLBACK(reduce_scatter_block);

    MCA_COLL_UCG_SAVE_FALLBACK(iallreduce);
    MCA_COLL_UCG_SAVE_FALLBACK(ibcast);
    MCA_COLL_UCG_SAVE_FALLBACK(ibarrier);
    MCA_COLL_UCG_SAVE_FALLBACK(ialltoallv);
    MCA_COLL_UCG_SAVE_FALLBACK(iscatter);
    MCA_COLL_UCG_SAVE_FALLBACK(iscatterv);
    MCA_COLL_UCG_SAVE_FALLBACK(igather);
    MCA_COLL_UCG_SAVE_FALLBACK(igatherv);
    MCA_COLL_UCG_SAVE_FALLBACK(iallgatherv);
    MCA_COLL_UCG_SAVE_FALLBACK(ireduce_scatter);
    MCA_COLL_UCG_SAVE_FALLBACK(ireduce_scatter_block);

    MCA_COLL_UCG_SAVE_FALLBACK(allreduce_init);
    MCA_COLL_UCG_SAVE_FALLBACK(bcast_init);
    MCA_COLL_UCG_SAVE_FALLBACK(barrier_init);
    MCA_COLL_UCG_SAVE_FALLBACK(alltoallv_init);
    MCA_COLL_UCG_SAVE_FALLBACK(scatter_init);
    MCA_COLL_UCG_SAVE_FALLBACK(scatterv_init);
    MCA_COLL_UCG_SAVE_FALLBACK(gather_init);
    MCA_COLL_UCG_SAVE_FALLBACK(gatherv_init);
    MCA_COLL_UCG_SAVE_FALLBACK(allgatherv_init);
    MCA_COLL_UCG_SAVE_FALLBACK(reduce_scatter_init);
    MCA_COLL_UCG_SAVE_FALLBACK(reduce_scatter_block_init);
    MCA_COLL_UCG_SAVE_FALLBACK(neighbor_alltoallw_init);

    return OMPI_SUCCESS;
}

static void mca_coll_ucg_free_fallback(mca_coll_ucg_module_t *ucg_module)
{
    MCA_COLL_UCG_FREE_FALLBACK(allreduce);
    MCA_COLL_UCG_FREE_FALLBACK(bcast);
    MCA_COLL_UCG_FREE_FALLBACK(barrier);
    MCA_COLL_UCG_FREE_FALLBACK(alltoallv);
    MCA_COLL_UCG_FREE_FALLBACK(scatter);
    MCA_COLL_UCG_FREE_FALLBACK(scatterv);
    MCA_COLL_UCG_FREE_FALLBACK(gather);
    MCA_COLL_UCG_FREE_FALLBACK(gatherv);
    MCA_COLL_UCG_FREE_FALLBACK(allgatherv);
    MCA_COLL_UCG_FREE_FALLBACK(reduce_scatter);
    MCA_COLL_UCG_FREE_FALLBACK(reduce_scatter_block);

    MCA_COLL_UCG_FREE_FALLBACK(iallreduce);
    MCA_COLL_UCG_FREE_FALLBACK(ibcast);
    MCA_COLL_UCG_FREE_FALLBACK(ibarrier);
    MCA_COLL_UCG_FREE_FALLBACK(ialltoallv);
    MCA_COLL_UCG_FREE_FALLBACK(iscatter);
    MCA_COLL_UCG_FREE_FALLBACK(iscatterv);
    MCA_COLL_UCG_FREE_FALLBACK(igather);
    MCA_COLL_UCG_FREE_FALLBACK(igatherv);
    MCA_COLL_UCG_FREE_FALLBACK(iallgatherv);
    MCA_COLL_UCG_FREE_FALLBACK(ireduce_scatter);
    MCA_COLL_UCG_FREE_FALLBACK(ireduce_scatter_block);

    MCA_COLL_UCG_FREE_FALLBACK(allreduce_init);
    MCA_COLL_UCG_FREE_FALLBACK(bcast_init);
    MCA_COLL_UCG_FREE_FALLBACK(barrier_init);
    MCA_COLL_UCG_FREE_FALLBACK(alltoallv_init);
    MCA_COLL_UCG_FREE_FALLBACK(scatter_init);
    MCA_COLL_UCG_FREE_FALLBACK(scatterv_init);
    MCA_COLL_UCG_FREE_FALLBACK(gather_init);
    MCA_COLL_UCG_FREE_FALLBACK(gatherv_init);
    MCA_COLL_UCG_FREE_FALLBACK(allgatherv_init);
    MCA_COLL_UCG_FREE_FALLBACK(reduce_scatter_init);
    MCA_COLL_UCG_FREE_FALLBACK(reduce_scatter_block_init);
    MCA_COLL_UCG_FREE_FALLBACK(neighbor_alltoallw_init);

    return;
}

static int mca_coll_ucg_create_group(mca_coll_ucg_module_t *module, ompi_communicator_t *comm)
{
    ucg_status_t rc;
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    ucg_group_params_t params;

    /* Set UCG group parameter*/
    params.field_mask = UCG_GROUP_PARAMS_FIELD_ID | UCG_GROUP_PARAMS_FIELD_SIZE | UCG_GROUP_PARAMS_FIELD_MYRANK |
                        UCG_GROUP_PARAMS_FIELD_RANK_MAP | UCG_GROUP_PARAMS_FIELD_OOB_GROUP;
    params.id = ompi_comm_get_cid(comm);
    params.size = (uint32_t)ompi_comm_size(comm);
    params.myrank = (ucg_rank_t)ompi_comm_rank(comm);
    mca_coll_ucg_fill_rank_map(&params.rank_map, comm);
    mca_coll_ucg_fill_group_oob_group(&params.oob_group, comm);
    mca_coll_ucg_fill_resolved_comm(&params.resolved_comm, comm);

    /* Initialize UCG group*/
    rc = ucg_group_create(cm->ucg_context, &params, &module->group);
    if (rc != UCG_OK) {
        UCG_ERROR("UCG create group failed: %s", ucg_status_string(rc));
        return OMPI_ERROR;
    }

    return OMPI_SUCCESS;
}

static int mca_coll_ucg_module_enable(mca_coll_base_module_t *module, ompi_communicator_t *comm)
{
    mca_coll_ucg_module_t *ucg_module = (mca_coll_ucg_module_t *)module;
    int rc;
    /* if any fails, resources will be freed in mca_coll_ucg_module_destruct() */
    rc = mca_coll_ucg_save_fallback(ucg_module, comm);
    if (rc != OMPI_SUCCESS) {
        UCG_INFO("Failed to save coll fallback, %d", rc);
        return rc;
    }

    rc = mca_coll_ucg_type_init();
    if (rc != OMPI_SUCCESS) {
        UCG_ERROR("Failed to init ucg type, %d", rc);
        return rc;
    }

    rc = mca_coll_ucg_create_group(ucg_module, comm);
    if (rc != OMPI_SUCCESS) {
        UCG_ERROR("Failed to create ucg group, %d", rc);
        return rc;
    }

    UCG_DEBUG("Module initialized");
    return OMPI_SUCCESS;
}

static ucg_collective_type_t mca_coll_ucg_str_to_op(const char *api)
{
    if (0 == strcmp(api, "allgatherv"))
        return UCG_COLLECTIVE_OP_ALLGATHERV;
    if (0 == strcmp(api, "iallgatherv"))
        return UCG_COLLECTIVE_OP_IALLGATHERV;
    if (0 == strcmp(api, "allgatherv_init"))
        return UCG_COLLECTIVE_OP_ALLGATHERV_INIT;
    if (0 == strcmp(api, "allreduce"))
        return UCG_COLLECTIVE_OP_ALLREDUCE;
    if (0 == strcmp(api, "iallreduce"))
        return UCG_COLLECTIVE_OP_IALLREDUCE;
    if (0 == strcmp(api, "allreduce_init"))
        return UCG_COLLECTIVE_OP_ALLREDUCE_INIT;
    if (0 == strcmp(api, "alltoallv"))
        return UCG_COLLECTIVE_OP_ALLTOALLV;
    if (0 == strcmp(api, "ialltoallv"))
        return UCG_COLLECTIVE_OP_IALLTOALLV;
    if (0 == strcmp(api, "alltoallv_init"))
        return UCG_COLLECTIVE_OP_ALLTOALLV_INIT;
    if (0 == strcmp(api, "barrier"))
        return UCG_COLLECTIVE_OP_BARRIER;
    if (0 == strcmp(api, "ibarrier"))
        return UCG_COLLECTIVE_OP_IBARRIER;
    if (0 == strcmp(api, "barrier_init"))
        return UCG_COLLECTIVE_OP_BARRIER_INIT;
    if (0 == strcmp(api, "bcast"))
        return UCG_COLLECTIVE_OP_BCAST;
    if (0 == strcmp(api, "ibcast"))
        return UCG_COLLECTIVE_OP_IBCAST;
    if (0 == strcmp(api, "bcast_init"))
        return UCG_COLLECTIVE_OP_BCAST_INIT;
    if (0 == strcmp(api, "gather"))
        return UCG_COLLECTIVE_OP_GATHER;
    if (0 == strcmp(api, "igather"))
        return UCG_COLLECTIVE_OP_IGATHER;
    if (0 == strcmp(api, "gather_init"))
        return UCG_COLLECTIVE_OP_GATHER_INIT;
    if (0 == strcmp(api, "gatherv"))
        return UCG_COLLECTIVE_OP_GATHERV;
    if (0 == strcmp(api, "igatherv"))
        return UCG_COLLECTIVE_OP_IGATHERV;
    if (0 == strcmp(api, "gatherv_init"))
        return UCG_COLLECTIVE_OP_GATHERV_INIT;
    if (0 == strcmp(api, "reduce_scatter_block"))
        return UCG_COLLECTIVE_OP_REDUCE_SCATTER_BLOCK;
    if (0 == strcmp(api, "ireduce_scatter_block"))
        return UCG_COLLECTIVE_OP_IREDUCE_SCATTER_BLOCK;
    if (0 == strcmp(api, "reduce_scatter_block_init"))
        return UCG_COLLECTIVE_OP_REDUCE_SCATTER_BLOCK_INIT;
    if (0 == strcmp(api, "reduce_scatter"))
        return UCG_COLLECTIVE_OP_REDUCE_SCATTER;
    if (0 == strcmp(api, "ireduce_scatter"))
        return UCG_COLLECTIVE_OP_IREDUCE_SCATTER;
    if (0 == strcmp(api, "reduce_scatter_init"))
        return UCG_COLLECTIVE_OP_REDUCE_SCATTER_INIT;
    if (0 == strcmp(api, "scatter"))
        return UCG_COLLECTIVE_OP_SCATTER;
    if (0 == strcmp(api, "iscatter"))
        return UCG_COLLECTIVE_OP_ISCATTER;
    if (0 == strcmp(api, "scatter_init"))
        return UCG_COLLECTIVE_OP_SCATTER_INIT;
    if (0 == strcmp(api, "scatterv"))
        return UCG_COLLECTIVE_OP_SCATTERV;
    if (0 == strcmp(api, "iscatterv"))
        return UCG_COLLECTIVE_OP_ISCATTERV;
    if (0 == strcmp(api, "scatterv_init"))
        return UCG_COLLECTIVE_OP_SCATTERV_INIT;
    if (0 == strcmp(api, "neighbor_alltoallw_init"))
        return UCG_COLLECTIVE_OP_NEIGHBOR_ALLTOALLW_INIT;
    return UCG_COLLECTIVE_OP_SIZE;
}

static bool mca_coll_ucg_is_api_enable(const char *api)
{
    ucg_collective_type_t op = mca_coll_ucg_str_to_op(api);
    if (op == UCG_COLLECTIVE_OP_SIZE) {
        UCG_WARN("no matched api %s", api);
        return false;
    }

    char **whitelist = mca_coll_ucg_component.whitelist;
    char **blacklist = mca_coll_ucg_component.blacklist;

    if (whitelist != NULL) {
        if (blacklist != NULL) {
            for (; *blacklist != NULL; ++blacklist) {
                if (!strcmp(*blacklist, api)) {
                    return false;
                }
            }
        }
        for (; *whitelist != NULL; ++whitelist) {
            if (!strcmp(*whitelist, api)) {
                mca_coll_ucg_component.ucg_list[op] = 1;
                return true;
            }
        }
        return false;
    }

    if (blacklist == NULL) {
        return true;
    }

    for (; *blacklist != NULL; ++blacklist) {
        if (!strcmp(*blacklist, api)) {
            return false;
        }
    }

    return true;
}

static bool mca_check_ucg_fun_cache_enable(char *coll_name)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    if (cm->coll_cache_list == NULL) {
        return false;
    }
    char **coll_cache_list = cm->coll_cache_list;
    for (; *coll_cache_list != NULL; ++coll_cache_list) {
        if (!strcmp(*coll_cache_list, coll_name)) {
            return true;
        }
    }
    return false;
}

static void mca_coll_ucg_module_construct(mca_coll_ucg_module_t *module)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    if (cm->enable_coll_cache != NULL) {
        UCG_DEBUG("Enable using cache %s", cm->enable_coll_cache);
        cm->coll_cache_list = opal_argv_split(cm->enable_coll_cache, ',');
    }
    memset((char *)module + sizeof(module->super), 0, sizeof(*module) - sizeof(module->super));
    module->super.coll_module_enable = mca_coll_ucg_module_enable;
    if (mca_coll_ucg_component.max_rcache_size > 0) {
        MCA_COLL_UCG_SET_CACHE_HANDLER(allreduce);
        MCA_COLL_UCG_SET_CACHE_HANDLER(barrier);
        MCA_COLL_UCG_SET_CACHE_HANDLER(bcast);
        MCA_COLL_UCG_SET_CACHE_HANDLER(scatter);
        MCA_COLL_UCG_SET_CACHE_HANDLER(gather);
        MCA_COLL_UCG_SET_CACHE_HANDLER(reduce_scatter);
        MCA_COLL_UCG_SET_CACHE_HANDLER(reduce_scatter_block);

        MCA_COLL_UCG_SET_CACHE_HANDLER(iallreduce);
        MCA_COLL_UCG_SET_CACHE_HANDLER(ibarrier);
        MCA_COLL_UCG_SET_CACHE_HANDLER(ibcast);
        MCA_COLL_UCG_SET_CACHE_HANDLER(iscatter);
        MCA_COLL_UCG_SET_CACHE_HANDLER(igather);
        MCA_COLL_UCG_SET_CACHE_HANDLER(ireduce_scatter);
        MCA_COLL_UCG_SET_CACHE_HANDLER(ireduce_scatter_block);
    } else {
        MCA_COLL_UCG_SET_HANDLER(allreduce);
        MCA_COLL_UCG_SET_HANDLER(barrier);
        MCA_COLL_UCG_SET_HANDLER(bcast);
        MCA_COLL_UCG_SET_HANDLER(scatter);
        MCA_COLL_UCG_SET_HANDLER(gather);
        MCA_COLL_UCG_SET_HANDLER(reduce_scatter);
        MCA_COLL_UCG_SET_HANDLER(reduce_scatter_block);

        MCA_COLL_UCG_SET_HANDLER(iallreduce);
        MCA_COLL_UCG_SET_HANDLER(ibarrier);
        MCA_COLL_UCG_SET_HANDLER(ibcast);
        MCA_COLL_UCG_SET_HANDLER(iscatter);
        MCA_COLL_UCG_SET_HANDLER(igather);
        MCA_COLL_UCG_SET_HANDLER(ireduce_scatter);
        MCA_COLL_UCG_SET_HANDLER(ireduce_scatter_block);
    }

    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(alltoallv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(scatterv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(gatherv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(allgatherv);

    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(ialltoallv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(iscatterv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(igatherv);
    MCA_COLL_UCG_CHECK_AND_SET_CACHE_HANDLER(iallgatherv);

    MCA_COLL_UCG_SET_HANDLER(allreduce_init);
    MCA_COLL_UCG_SET_HANDLER(barrier_init);
    MCA_COLL_UCG_SET_HANDLER(bcast_init);
    MCA_COLL_UCG_SET_HANDLER(alltoallv_init);
    MCA_COLL_UCG_SET_HANDLER(scatter_init);
    MCA_COLL_UCG_SET_HANDLER(scatterv_init);
    MCA_COLL_UCG_SET_HANDLER(gather_init);
    MCA_COLL_UCG_SET_HANDLER(gatherv_init);
    MCA_COLL_UCG_SET_HANDLER(allgatherv_init);
    MCA_COLL_UCG_SET_HANDLER(reduce_scatter_init);
    MCA_COLL_UCG_SET_HANDLER(reduce_scatter_block_init);
    MCA_COLL_UCG_SET_HANDLER(neighbor_alltoallw_init);
    return;
}

static void mca_coll_ucg_module_destruct(mca_coll_ucg_module_t *ucg_module)
{
    if (ucg_module->group != NULL) {
        if (mca_coll_ucg_component.max_rcache_size > 0) {
            mca_coll_ucg_rcache_del_by_comm(ucg_module->comm);
        }
        ucg_group_destroy(ucg_module->group);
        ucg_module->group = NULL;
    }

    /* kv must be freed before component close */
    if (ucg_module->comm == &ompi_mpi_comm_world.comm) {
        mca_coll_ucg_type_free_kv();
    }

    mca_coll_ucg_free_fallback(ucg_module);
    return;
}

OBJ_CLASS_INSTANCE(mca_coll_ucg_module_t, mca_coll_base_module_t, mca_coll_ucg_module_construct,
                   mca_coll_ucg_module_destruct);

int mca_coll_ucg_init_query(bool enable_progress_threads, bool enable_mpi_threads)
{
    return OMPI_SUCCESS;
}

mca_coll_base_module_t *mca_coll_ucg_comm_query(ompi_communicator_t *comm, int *priority)
{
    mca_coll_ucg_component_t *cm = &mca_coll_ucg_component;
    mca_coll_ucg_module_t *ucg_module;

    if ((OMPI_COMM_IS_INTER(comm)) || (ompi_comm_size(comm) < 2)) {
        return NULL;
    }

    ucg_module = OBJ_NEW(mca_coll_ucg_module_t);
    if (ucg_module == NULL) {
        return NULL;
    }
    ucg_module->comm = comm;
    *priority = cm->priority;
    return &(ucg_module->super);
}
