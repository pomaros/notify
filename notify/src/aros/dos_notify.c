/*
 * dos.library glue for notify's AROS backend (src/aros/mod.rs).
 *
 * Built by build.rs with cc-rs only when the target OS is AROS, against the
 * SDK named by AROS_SDK. The library bases (SysBase, DOSBase) come from the
 * C startup every AROS program links.
 *
 * Every function except notify_aros_wake() runs on the watcher thread: the
 * message port and the wake signal belong to the task that opened them.
 */

#include <proto/exec.h>
#include <proto/dos.h>

#include <dos/dos.h>
#include <dos/dosextens.h>
#include <dos/exall.h>
#include <dos/notify.h>
#include <exec/memory.h>
#include <exec/ports.h>
#include <exec/tasks.h>

#include <stdint.h>
#include <string.h>

/* Recursive directory watches (dos/notify.h of AROS since December 2026).
 * With an older SDK the request is still made: a handler that does not know
 * NRF_SUBTREE leaves NRF_SUBTREE_ACTIVE clear and the backend falls back to
 * one watch per directory. */
#ifndef NRF_SUBTREE
#define NRF_SUBTREE (1UL << 5)
#define NRF_SUBTREE_ACTIVE (1UL << 30)
#define NSMF_RESCAN 1UL
struct NotifySubtreeMessage
{
    struct NotifyMessage nsm_Message;
    ULONG nsm_Flags;
    UWORD nsm_Length;
    UBYTE nsm_Name[1024];
};
#endif

struct notify_aros_port {
    struct MsgPort *port;
    struct Task *task;
    ULONG wake;
};

/* Wait() result bits. */
#define NOTIFY_AROS_MESSAGES 1u
#define NOTIFY_AROS_WAKE 2u
/* SIGBREAKF_CTRL_C: pthread_cancel(), which the C library's exit sends to
 * every thread still running. */
#define NOTIFY_AROS_STOP 4u

/* notify_aros_next() kinds. */
#define NOTIFY_AROS_CHANGED 0u
#define NOTIFY_AROS_PATH 1u
#define NOTIFY_AROS_RESCAN 2u

/* Opens the watcher's message port and wake signal in the calling task, and
 * turns DOS requesters off for it: a watcher has no window to put one in
 * front of, and a volume that went away must fail the call, not ask for the
 * disk. */
void *notify_aros_open(void)
{
    struct notify_aros_port *self;
    struct Task *task = FindTask(NULL);
    BYTE signal;

    self = AllocVec(sizeof(*self), MEMF_PUBLIC | MEMF_CLEAR);
    if (self == NULL)
        return NULL;
    self->port = CreateMsgPort();
    if (self->port == NULL) {
        FreeVec(self);
        return NULL;
    }
    signal = AllocSignal(-1);
    if (signal == -1) {
        DeleteMsgPort(self->port);
        FreeVec(self);
        return NULL;
    }
    self->wake = 1UL << signal;
    self->task = task;
    if (task->tc_Node.ln_Type == NT_PROCESS)
        ((struct Process *)task)->pr_WindowPtr = (APTR)-1;
    return self;
}

void notify_aros_close(void *handle)
{
    struct notify_aros_port *self = handle;
    struct Message *msg;
    ULONG bit = 0;

    while ((msg = GetMsg(self->port)) != NULL)
        ReplyMsg(msg);
    DeleteMsgPort(self->port);
    while (!(self->wake & (1UL << bit)))
        bit++;
    FreeSignal(bit);
    FreeVec(self);
}

/* Any task may call this. */
void notify_aros_wake(void *handle)
{
    struct notify_aros_port *self = handle;
    Signal(self->task, self->wake);
}

uint32_t notify_aros_wait(void *handle)
{
    struct notify_aros_port *self = handle;
    ULONG port = 1UL << self->port->mp_SigBit;
    ULONG got = Wait(port | self->wake | SIGBREAKF_CTRL_C);
    return ((got & port) ? NOTIFY_AROS_MESSAGES : 0) |
        ((got & self->wake) ? NOTIFY_AROS_WAKE : 0) |
        ((got & SIGBREAKF_CTRL_C) ? NOTIFY_AROS_STOP : 0);
}

/* Sleeps without reaching a pthread cancellation point: a watcher cancelled
 * at program exit must first end its requests. */
void notify_aros_delay(uint32_t ticks)
{
    Delay(ticks);
}

/* A NotifyRequest and its name in one public allocation: the handler reads
 * both from its own task. */
struct notify_aros_request {
    struct NotifyRequest request;
    char name[1];
};

/* Starts a notification on `name` that sends messages to the port, waiting
 * for each reply so that the handler coalesces a burst instead of queueing
 * it. With `subtree` it asks for a recursive watch and reports through
 * `*active` whether the handler took it as one. NULL on failure, with the
 * DOS error in `*error`. */
void *notify_aros_start(void *handle, const char *name, uint64_t id,
    int32_t subtree, int32_t *active, int32_t *error)
{
    struct notify_aros_port *self = handle;
    size_t length = strlen(name);
    struct notify_aros_request *entry;

    *active = 0;
    *error = 0;
    entry = AllocVec(sizeof(*entry) + length, MEMF_PUBLIC | MEMF_CLEAR);
    if (entry == NULL) {
        *error = ERROR_NO_FREE_STORE;
        return NULL;
    }
    memcpy(entry->name, name, length + 1);
    entry->request.nr_Name = (STRPTR)entry->name;
    entry->request.nr_UserData = (IPTR)id;
    entry->request.nr_Flags = NRF_SEND_MESSAGE | NRF_WAIT_REPLY |
        (subtree ? NRF_SUBTREE : 0);
    entry->request.nr_stuff.nr_Msg.nr_Port = self->port;
    if (!StartNotify(&entry->request)) {
        *error = IoErr();
        if (*error == 0)
            *error = ERROR_OBJECT_NOT_FOUND;
        FreeVec(entry);
        return NULL;
    }
    *active = (entry->request.nr_Flags & NRF_SUBTREE_ACTIVE) ? 1 : 0;
    return entry;
}

/* Ends the notification. Messages still queued at the port for it are taken
 * back by EndNotify(); the memory stays valid until notify_aros_free(), since
 * a handler can still be looking at a reply it has not processed. */
void notify_aros_end(void *request)
{
    struct notify_aros_request *entry = request;
    EndNotify(&entry->request);
}

void notify_aros_free(void *request)
{
    FreeVec(request);
}

/* Takes the next message off the port, copies what it carries and replies to
 * it. Returns 0 when the port is empty. A NotifySubtreeMessage carries a path
 * relative to the watched directory (copied into `name`, `*length` bytes) or
 * asks for a rescan; a plain NotifyMessage only says that the watched object
 * changed. */
int32_t notify_aros_next(void *handle, uint64_t *id, uint32_t *kind,
    uint8_t *name, uint32_t capacity, uint32_t *length)
{
    struct notify_aros_port *self = handle;
    struct Message *msg = GetMsg(self->port);
    struct NotifyMessage *note = (struct NotifyMessage *)msg;

    if (msg == NULL)
        return 0;
    *id = (uint64_t)note->nm_NReq->nr_UserData;
    *kind = NOTIFY_AROS_CHANGED;
    *length = 0;
    if (msg->mn_Length >= sizeof(struct NotifySubtreeMessage)) {
        struct NotifySubtreeMessage *event = (struct NotifySubtreeMessage *)msg;
        if ((event->nsm_Flags & NSMF_RESCAN) || event->nsm_Length == 0 ||
            event->nsm_Length > capacity ||
            event->nsm_Length >= sizeof(event->nsm_Name)) {
            *kind = NOTIFY_AROS_RESCAN;
        } else {
            *kind = NOTIFY_AROS_PATH;
            memcpy(name, event->nsm_Name, event->nsm_Length);
            *length = event->nsm_Length;
        }
    }
    ReplyMsg(msg);
    return 1;
}

static int32_t entry_kind(LONG type)
{
    /* 1 directory, 0 file, 2 anything else (soft links, hard links to
     * directories, pipes): never descended into. */
    switch (type) {
    case ST_ROOT:
    case ST_USERDIR:
        return 1;
    case ST_FILE:
    case ST_LINKFILE:
        return 0;
    default:
        return 2;
    }
}

static uint64_t stamp(ULONG days, ULONG mins, ULONG ticks)
{
    return ((uint64_t)days * 1440u + mins) * (uint64_t)(TICKS_PER_SECOND * 60) + ticks;
}

typedef void (*notify_aros_entry_fn)(void *context, const uint8_t *name,
    uint32_t length, int32_t kind, uint64_t size, uint64_t stamp);

/* Lists a directory with ExAll(), one packet per buffer of entries. Returns
 * 0, or -1 with the DOS error in `*error`. */
int32_t notify_aros_list(const char *path, notify_aros_entry_fn entry,
    void *context, int32_t *error)
{
    enum { BUFFER = 8192 };
    struct ExAllControl *control;
    struct ExAllData *data;
    APTR buffer;
    BPTR lock;
    BOOL more;
    LONG failure = 0;

    *error = 0;
    lock = Lock((CONST_STRPTR)path, SHARED_LOCK);
    if (lock == BNULL) {
        *error = IoErr();
        return -1;
    }
    control = AllocDosObject(DOS_EXALLCONTROL, NULL);
    buffer = AllocVec(BUFFER, MEMF_ANY);
    if (control == NULL || buffer == NULL) {
        failure = ERROR_NO_FREE_STORE;
    } else {
        control->eac_LastKey = 0;
        do {
            more = ExAll(lock, buffer, BUFFER, ED_DATE, control);
            if (!more && IoErr() != ERROR_NO_MORE_ENTRIES)
                failure = IoErr();
            if (control->eac_Entries == 0)
                continue;
            for (data = buffer; data != NULL; data = data->ed_Next)
                entry(context, (const uint8_t *)data->ed_Name,
                    (uint32_t)strlen((const char *)data->ed_Name),
                    entry_kind(data->ed_Type), data->ed_Size,
                    stamp(data->ed_Days, data->ed_Mins, data->ed_Ticks));
        } while (more);
    }
    if (buffer != NULL)
        FreeVec(buffer);
    if (control != NULL)
        FreeDosObject(DOS_EXALLCONTROL, control);
    UnLock(lock);
    if (failure != 0) {
        *error = failure;
        return -1;
    }
    return 0;
}

/* Examines one object. Returns 1 with its kind, size and date, 0 when it does
 * not exist, 2 when it exists but is held exclusively (a file being written),
 * or -1 with the DOS error in `*error`. */
int32_t notify_aros_stat(const char *path, int32_t *kind, uint64_t *size,
    uint64_t *date, int32_t *error)
{
    struct FileInfoBlock *fib;
    BPTR lock;
    int32_t result = 1;

    *error = 0;
    lock = Lock((CONST_STRPTR)path, SHARED_LOCK);
    if (lock == BNULL) {
        LONG code = IoErr();
        if (code == ERROR_OBJECT_NOT_FOUND || code == ERROR_DIR_NOT_FOUND)
            return 0;
        if (code == ERROR_OBJECT_IN_USE)
            return 2;
        *error = code;
        return -1;
    }
    fib = AllocDosObject(DOS_FIB, NULL);
    if (fib == NULL) {
        *error = ERROR_NO_FREE_STORE;
        result = -1;
    } else if (!Examine(lock, fib)) {
        *error = IoErr();
        result = -1;
    } else {
        *kind = entry_kind(fib->fib_DirEntryType);
        *size = (uint64_t)fib->fib_Size;
        *date = stamp(fib->fib_Date.ds_Days, fib->fib_Date.ds_Minute,
            fib->fib_Date.ds_Tick);
    }
    if (fib != NULL)
        FreeDosObject(DOS_FIB, fib);
    UnLock(lock);
    return result;
}
