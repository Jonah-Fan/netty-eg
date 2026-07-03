# Netty Server Lifecycle — Phase-by-Phase Trace

> **Version**: Netty 4.2.15.Final
> **Source**: locally extracted `netty-transport-4.2.15.Final-sources.jar` and `netty-common-4.2.15.Final-sources.jar`
> **Companion diagram**: [`netty-server-flow.puml`](./netty-server-flow.puml) — this document follows its 9 phases in order
> **Chinese version**: [`netty-server-flow.zh.md`](./netty-server-flow.zh.md)

---

## 0. Conventions

### 0.1 Bootstrap code

The trace follows this server bootstrap code:

```java
EventLoopGroup boss   = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
EventLoopGroup worker = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
ServerBootstrap b = new ServerBootstrap()
    .group(boss, worker)
    .channel(NioServerSocketChannel.class)
    .childHandler(new ChannelInitializer<SocketChannel>() {
        protected void initChannel(SocketChannel ch) {
            ch.pipeline().addLast(new MyServerHandler());
        }
    });
ChannelFuture f = b.bind(8080).sync();
f.channel().closeFuture().sync();
boss.shutdownGracefully();
worker.shutdownGracefully();
```

### 0.2 Per-message format

Each sequence message is described in four sections (omitted if empty):

- **Execution**: class and method path, with the actual executed code block
- **Trigger**: who calls this method and why
- **Return**: return value or callback timing
- **Side effects**: field, state, and JDK resource changes after execution
- **Semantics**: why the design is this way; preconditions, parameter sources, relations to other steps

### 0.3 Source block convention

```java
// file path (relative to netty source jar extraction)
method signature {
    code line;                                         // * key action, or → Phase X.Y jump
}
```

- `*` marks key actions (JDK calls, field assignments, event firing)
- `→ Phase X.Y` marks cross-phase jumps
- Omitted code is shown as `...` with brief explanation

### 0.4 Glossary

| Term | Meaning |
|---|---|
| EventLoop thread | The worker thread held by `SingleThreadIoEventLoop`, responsible for IO and task execution |
| User thread | The main thread calling `bootstrap.bind(...)` |
| EL thread | Short for EventLoop thread |
| Register | The action of associating a JDK `SelectableChannel` with a JDK `Selector` |
| Activate | A channel enters `isActive() == true` state |
| Submit ops | Call `key.interestOps(...)` to change the events the selector listens to |

---

## Phase 0-1: Bootstrap & EventLoopGroup construction

### Phase overview

- **Start**: user code enters `new ServerBootstrap()` and `new MultiThreadIoEventLoopGroup(...)`.
- **End**: `boss` and `worker` (both `MultiThreadIoEventLoopGroup`) are constructed; each holds `CPU*2` `SingleThreadIoEventLoop` instances; each loop holds its own `NioIoHandler` and JDK `Selector`.
- **Key actions**: open JDK `Selector`; reflectively replace its internal `selectedKeys` field with Netty's `SelectedSelectionKeySet`.
- **Not started**: EventLoop worker threads are not started yet; they lazy-start on the first `eventLoop.execute(...)` in Phase 4.

### Trace

#### 1. `U -> SB: new ServerBootstrap()`

**Execution**:
```java
// io/netty/bootstrap/ServerBootstrap.java
public ServerBootstrap() { }
```

**Trigger**: user code `new ServerBootstrap()`.
**Return**: empty `ServerBootstrap` instance.
**Side effects**: all fields (`group`, `childGroup`, `childHandler`, `childOptions`, `childAttrs`) hold defaults (null or empty Map).
**Semantics**: Bootstrap is a configuration collector; it does not hold network resources itself. The empty constructor is enough; subsequent `.group()`, `.channel()`, `.childHandler()` chain calls fill fields.

#### 2. `U -> BG: new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory())`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
public static IoHandlerFactory newFactory() {
    return newFactory(SelectorProvider.provider(), DefaultSelectStrategyFactory.INSTANCE);
}

public static IoHandlerFactory newFactory(final SelectorProvider selectorProvider,
                                          final SelectStrategyFactory selectStrategyFactory) {
    ObjectUtil.checkNotNull(selectorProvider, "selectorProvider");
    ObjectUtil.checkNotNull(selectStrategyFactory, "selectStrategyFactory");
    return new IoHandlerFactory() {
        @Override
        public IoHandler newHandler(ThreadAwareExecutor executor) {
            return new NioIoHandler(executor, selectorProvider, selectStrategyFactory.newSelectStrategy());
        }
        @Override
        public boolean isChangingThreadSupported() { return true; }
    };
}
```

```java
// io/netty/channel/MultiThreadIoEventLoopGroup.java
public MultiThreadIoEventLoopGroup(IoHandlerFactory ioHandlerFactory) {
    this(0, ioHandlerFactory);
}
public MultiThreadIoEventLoopGroup(int nThreads, IoHandlerFactory ioHandlerFactory) {
    this(nThreads, (Executor) null, ioHandlerFactory);
}
public MultiThreadIoEventLoopGroup(int nThreads, Executor executor, IoHandlerFactory ioHandlerFactory) {
    super(nThreads, executor, ioHandlerFactory);
}
```

**Trigger**: user code `new MultiThreadIoEventLoopGroup(...)`.
**Return**: `MultiThreadIoEventLoopGroup` instance with child EventLoops constructed.
**Side effects**: none yet; actual construction happens in parent `MultithreadEventExecutorGroup` (next step).
**Semantics**: `NioIoHandler.newFactory()` returns an `IoHandlerFactory` — a factory of factories. Each EventLoop later calls `newHandler(executor)` to obtain its own `NioIoHandler`. This is the IoHandler abstraction introduced in 4.2, letting the same EventLoop implementation host different IO strategies (NIO/Epoll/IoUring).

#### 3. `loop: BG -> EL: new SingleThreadIoEventLoop(this, executor, ioHandlerFactory)` × nThreads

**Execution**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java  (grandparent of MultiThreadIoEventLoopGroup)
protected MultithreadEventExecutorGroup(int nThreads, Executor executor,
                                        EventExecutorChooserFactory chooserFactory, Object... args) {
    checkPositive(nThreads, "nThreads");

    if (executor == null) {
        executor = new ThreadPerTaskExecutor(newDefaultThreadFactory());   // * each task on a fresh thread
    }

    children = new EventExecutor[nThreads];

    for (int i = 0; i < nThreads; i ++) {
        boolean success = false;
        try {
            children[i] = newChild(executor, args);                        // * create SingleThreadIoEventLoop
            success = true;
        } catch (Exception e) {
            throw new IllegalStateException("failed to create a child event loop", e);
        } finally {
            if (!success) {
                // rollback: close already-created children and wait for termination
                for (int j = 0; j < i; j ++) {
                    children[j].shutdownGracefully();
                }
                for (int j = 0; j < i; j ++) {
                    EventExecutor e = children[j];
                    try {
                        while (!e.isTerminated()) {
                            e.awaitTermination(Integer.MAX_VALUE, TimeUnit.SECONDS);
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
    }
    chooser = chooserFactory.newChooser(children);                         // * round-robin chooser

    final FutureListener<Object> terminationListener = future -> {
        if (terminatedChildren.incrementAndGet() == children.length) {
            terminationFuture.setSuccess(null);                            // group's terminationFuture completes only after all children terminate
        }
    };
    for (EventExecutor e: children) {
        e.terminationFuture().addListener(terminationListener);
    }
    ...
}
```

```java
// io/netty/channel/MultiThreadIoEventLoopGroup.java
@Override
protected EventLoop newChild(Executor executor, Object... args) throws Exception {
    IoHandlerFactory handlerFactory = (IoHandlerFactory) args[0];
    Object[] argsCopy;
    if (args.length > 1) {
        argsCopy = new Object[args.length - 1];
        System.arraycopy(args, 1, argsCopy, 0, argsCopy.length);
    } else {
        argsCopy = EmptyArrays.EMPTY_OBJECTS;
    }
    return newChild(executor, handlerFactory, argsCopy);
}

protected IoEventLoop newChild(Executor executor, IoHandlerFactory ioHandlerFactory,
                               @SuppressWarnings("unused") Object... args) {
    return new SingleThreadIoEventLoop(this, executor, ioHandlerFactory);
}
```

**Trigger**: `MultithreadEventExecutorGroup` constructor's `for (int i = 0; i < nThreads; i ++)` loop.
**Return**: each iteration returns a `SingleThreadIoEventLoop` stored in `children[i]`.
**Side effects**:
- `children` array filled with `nThreads` EventLoops
- `chooser` set to `DefaultEventExecutorChooserFactory.newChooser(children)`; later `next()` selects a loop via round-robin
- Each child gets a `terminationListener` (used in Phase 9)
**Semantics**: `nThreads` defaults to `CPU * 2` (`DEFAULT_EVENT_LOOP_THREADS`). `ThreadPerTaskExecutor` uses `DefaultThreadFactory` to create threads, **but the threads are not started yet** — `ThreadPerTaskExecutor` does `new Thread(task).start()` on each `execute(task)`. The real thread start happens in Phase 4's `eventLoop.execute(...)`.

#### 4. `EL -> NH: ioHandlerFactory.newHandler(this) — new NioIoHandler`

**Execution**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
public SingleThreadIoEventLoop(IoEventLoopGroup parent, Executor executor, IoHandlerFactory ioHandlerFactory) {
    super(parent, executor, false,
            ObjectUtil.checkNotNull(ioHandlerFactory, "ioHandlerFactory").isChangingThreadSupported());
    this.maxTaskProcessingQuantumNs = DEFAULT_MAX_TASK_PROCESSING_QUANTUM_NS;
    this.ioHandler = ioHandlerFactory.newHandler(this);                   // * new NioIoHandler
}
```

**Trigger**: `new SingleThreadIoEventLoop(...)` constructor.
**Return**: a `NioIoHandler` instance, stored in `this.ioHandler`.
**Side effects**: `SingleThreadIoEventLoop.ioHandler` field assigned; later `register(...)` and `runIo()` go through it.
**Semantics**: Each EventLoop owns its own `NioIoHandler`, i.e. its own JDK `Selector`. This lets each EL thread only select on its own selector, avoiding cross-thread synchronization.

#### 5. `EL -> NH: new NioIoHandler(executor, provider, strategy)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
private NioIoHandler(ThreadAwareExecutor executor, SelectorProvider selectorProvider,
                     SelectStrategy strategy) {
    this.executor = ObjectUtil.checkNotNull(executor, "executionContext");
    this.provider = ObjectUtil.checkNotNull(selectorProvider, "selectorProvider");
    this.selectStrategy = ObjectUtil.checkNotNull(strategy, "selectStrategy");
    final SelectorTuple selectorTuple = openSelector();                   // * → step 6
    this.selector = selectorTuple.selector;
    this.unwrappedSelector = selectorTuple.unwrappedSelector;
}
```

**Trigger**: `ioHandlerFactory.newHandler(this)` calls `new NioIoHandler(...)`.
**Return**: `NioIoHandler` instance holding `executor`, `provider`, `selectStrategy`, `selector`, `unwrappedSelector`.
**Side effects**: `executor` points to the EventLoop itself (it implements `ThreadAwareExecutor`); `selector` and `unwrappedSelector` are assigned in `openSelector()` next.
**Semantics**: `executor` is later used to determine the executing thread in the `register` flow; `selectStrategy` decides select behavior in Phase 6 main loop; `unwrappedSelector` is the raw JDK `Selector` where all `select` and `register` happen.

#### 6. `EL -> NH: openSelector() — reflectively replace selectedKeys with SelectedSelectionKeySet`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — openSelector()
private SelectorTuple openSelector() {
    final Selector unwrappedSelector;
    try {
        unwrappedSelector = provider.openSelector();                      // * JDK Selector.open()
    } catch (IOException e) {
        throw new ChannelException("failed to open a new selector", e);
    }

    if (DISABLE_KEY_SET_OPTIMIZATION) {
        return new SelectorTuple(unwrappedSelector);
    }

    // Locate sun.nio.ch.SelectorImpl via reflection
    Object maybeSelectorImplClass = AccessController.doPrivileged(new PrivilegedAction<Object>() {
        @Override
        public Object run() {
            try {
                return Class.forName("sun.nio.ch.SelectorImpl", false, PlatformDependent.getSystemClassLoader());
            } catch (Throwable cause) { return cause; }
        }
    });

    if (!(maybeSelectorImplClass instanceof Class) ||
            !((Class<?>) maybeSelectorImplClass).isAssignableFrom(unwrappedSelector.getClass())) {
        return new SelectorTuple(unwrappedSelector);
    }

    final Class<?> selectorImplClass = (Class<?>) maybeSelectorImplClass;
    final SelectedSelectionKeySet selectedKeySet = new SelectedSelectionKeySet();   // * Netty's array-backed set

    // Replace SelectorImpl's selectedKeys / publicSelectedKeys via reflection or Unsafe
    Object maybeException = AccessController.doPrivileged(new PrivilegedAction<Object>() {
        @Override
        public Object run() {
            try {
                Field selectedKeysField = selectorImplClass.getDeclaredField("selectedKeys");
                Field publicSelectedKeysField = selectorImplClass.getDeclaredField("publicSelectedKeys");

                if (PlatformDependent.javaVersion() >= 9 && PlatformDependent.hasUnsafe()) {
                    // Prefer Unsafe — works on JDK 9+ without --add-opens
                    long selectedKeysFieldOffset = PlatformDependent.objectFieldOffset(selectedKeysField);
                    long publicSelectedKeysFieldOffset = PlatformDependent.objectFieldOffset(publicSelectedKeysField);
                    if (selectedKeysFieldOffset != -1 && publicSelectedKeysFieldOffset != -1) {
                        PlatformDependent.putObject(unwrappedSelector, selectedKeysFieldOffset, selectedKeySet);
                        PlatformDependent.putObject(unwrappedSelector, publicSelectedKeysFieldOffset, selectedKeySet);
                        return null;
                    }
                }
                // Fall back to reflection
                Throwable cause = ReflectionUtil.trySetAccessible(selectedKeysField, true);
                if (cause != null) return cause;
                cause = ReflectionUtil.trySetAccessible(publicSelectedKeysField, true);
                if (cause != null) return cause;
                selectedKeysField.set(unwrappedSelector, selectedKeySet);
                publicSelectedKeysField.set(unwrappedSelector, selectedKeySet);
                return null;
            } catch (NoSuchFieldException | IllegalAccessException e) {
                return e;
            }
        }
    });

    if (maybeException instanceof Exception) {
        selectedKeys = null;
        return new SelectorTuple(unwrappedSelector);
    }
    selectedKeys = selectedKeySet;                                         // * stored on NioIoHandler field
    return new SelectorTuple(unwrappedSelector,
            new SelectedSelectionKeySetSelector(unwrappedSelector, selectedKeySet));
}
```

**Trigger**: `NioIoHandler` constructor calls `openSelector()`.
**Return**: `SelectorTuple` containing `unwrappedSelector` (raw JDK Selector) and a wrapped `selector` (`SelectedSelectionKeySetSelector` that forwards the Set returned by `select()` to `SelectedSelectionKeySet`).
**Side effects**:
- JDK `Selector` is open
- `sun.nio.ch.SelectorImpl`'s `selectedKeys` and `publicSelectedKeys` fields are replaced with `SelectedSelectionKeySet` (array-backed, no iterator allocation)
- `NioIoHandler.selectedKeys` points to the same set; Phase 6's `processSelectedKeysOptimized()` iterates this array directly
**Semantics**: JDK `Selector.selectedKeys()` defaults to `HashSet`, which allocates an iterator per iteration, producing garbage in IO-intensive scenarios. Netty replaces it with an array-based set: `SelectionKey` is `add`ed to the end, traversed by index, then `reset()` clears the size — zero iterator allocation. This is one of Netty's most important NIO optimizations.

### Phase end state

| Field / resource | State |
|---|---|
| `boss` / `worker` | each holds `CPU*2` `SingleThreadIoEventLoop` |
| each `SingleThreadIoEventLoop.ioHandler` | one `NioIoHandler` instance |
| each `NioIoHandler.unwrappedSelector` | one open JDK `Selector` |
| each `NioIoHandler.selectedKeys` | one `SelectedSelectionKeySet` array, replaced into JDK Selector internals |
| EventLoop worker threads | **not started**; lazy-start on Phase 4's `eventLoop.execute(...)` |
| `chooser` | round-robin; `PowerOfTwoEventExecutorChooser` if thread count is a power of two, else `GenericEventExecutorChooser` |

---

## Phase 2-3: configure & create channel

### Phase overview

- **Start**: user code `.group(boss, worker)`.
- **End**: `NioServerSocketChannel` created and initialized (with `ChannelInitializer` installed); handed to boss group for registration.
- **Key actions**:
  1. Configure ServerBootstrap fields: group, channelFactory, childHandler, etc.
  2. `bind(port)` triggers `doBind` → `initAndRegister`.
  3. Reflectively create `NioServerSocketChannel`; open JDK `ServerSocketChannel`; set non-blocking; store `OP_ACCEPT`.
  4. `ServerBootstrap.init` installs `ChannelInitializer` (runs after registration).

### Trace

#### 1. `U -> SB: .group(parent, child).channel(NioServerSocketChannel.class).childHandler(...)`

**Execution** (three chain calls):

```java
// io/netty/bootstrap/ServerBootstrap.java
public ServerBootstrap group(EventLoopGroup parentGroup, EventLoopGroup childGroup) {
    super.group(parentGroup);
    if (this.childGroup != null) {
        throw new IllegalStateException("childGroup set already");
    }
    this.childGroup = ObjectUtil.checkNotNull(childGroup, "childGroup");
    return this;
}

// io/netty/bootstrap/AbstractBootstrap.java
public B group(EventLoopGroup group) {
    ObjectUtil.checkNotNull(group, "group");
    if (this.group != null) {
        throw new IllegalStateException("group set already");
    }
    this.group = group;                                                   // * ServerBootstrap.group = boss
    return self();
}

public B channel(Class<? extends C> channelClass) {
    return channelFactory(new ReflectiveChannelFactory<C>(
            ObjectUtil.checkNotNull(channelClass, "channelClass")));
}

public B channelFactory(ChannelFactory<? extends C> channelFactory) {
    ObjectUtil.checkNotNull(channelFactory, "channelFactory");
    if (this.channelFactory != null) {
        throw new IllegalStateException("channelFactory set already");
    }
    this.channelFactory = channelFactory;                                 // * store ReflectiveChannelFactory
    return self();
}

// io/netty/channel/ReflectiveChannelFactory.java
public ReflectiveChannelFactory(Class<? extends T> clazz) {
    ObjectUtil.checkNotNull(clazz, "clazz");
    try {
        this.constructor = clazz.getConstructor();                        // * grab NioServerSocketChannel no-arg ctor
    } catch (NoSuchMethodException e) {
        throw new IllegalArgumentException("Class " + StringUtil.simpleClassName(clazz) +
                " does not have a public non-arg constructor", e);
    }
}

// io/netty/bootstrap/ServerBootstrap.java
public ServerBootstrap childHandler(ChannelHandler childHandler) {
    this.childHandler = ObjectUtil.checkNotNull(childHandler, "childHandler");
    return this;
}
```

**Trigger**: user chain calls.
**Return**: `this` (for chaining).
**Side effects**:
- `AbstractBootstrap.group = boss`
- `ServerBootstrap.childGroup = worker`
- `AbstractBootstrap.channelFactory = ReflectiveChannelFactory(NioServerSocketChannel.class)`
- `ServerBootstrap.childHandler = user's ChannelInitializer`
**Semantics**: `channel(Class)` doesn't store the class directly; it wraps it in `ReflectiveChannelFactory` — because later `AbstractBootstrap` only holds the `ChannelFactory` interface, allowing users to replace it with a custom factory (via `channelFactory(...)`). `group` can be set only once; throws `IllegalStateException` to prevent misuse.

#### 2. `U -> SB: bind(port)`

**Execution**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
public ChannelFuture bind(SocketAddress localAddress) {
    validate();                                                           // * check group/channelFactory/childHandler
    return doBind(ObjectUtil.checkNotNull(localAddress, "localAddress"));
}

public B validate() {
    if (group == null) {
        throw new IllegalStateException("group not set");
    }
    if (channelFactory == null) {
        throw new IllegalStateException("channel or channelFactory not set");
    }
    return self();
}

// io/netty/bootstrap/ServerBootstrap.java
@Override
public ServerBootstrap validate() {
    super.validate();
    if (childHandler == null) {
        throw new IllegalStateException("childHandler not set");
    }
    if (childGroup == null) {
        logger.warn("childGroup is not set. Using parentGroup instead.");
        childGroup = config.group();
    }
    return this;
}
```

**Trigger**: user code `b.bind(8080)`.
**Return**: `ChannelFuture`, set to success when bind completes.
**Side effects**: none; just validation.
**Semantics**: `validate()` is fail-fast, ensuring required fields are configured before `doBind` allocates resources. When `childGroup` is null, it falls back to `parentGroup` (compatibility) with a warning.

#### 3. `SB -> AB: bind(localAddress)` → `AB -> AB: doBind(localAddress)`

**Execution**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
private ChannelFuture doBind(final SocketAddress localAddress) {
    final ChannelFuture regFuture = initAndRegister();                   // * → Phase 2-3 step 4 + Phase 4
    final Channel channel = regFuture.channel();
    if (regFuture.cause() != null) {
        return regFuture;                                                 // creation or register failed
    }

    if (regFuture.isDone()) {
        // synchronous registration complete — bind directly
        ChannelPromise promise = channel.newPromise();
        doBind0(regFuture, channel, localAddress, promise);              // * → Phase 5 step 1
        return promise;
    } else {
        // async registration — add listener to bind once register completes
        final PendingRegistrationPromise promise = new PendingRegistrationPromise(channel);
        regFuture.addListener(future -> {
            Throwable cause = future.cause();
            if (cause != null) {
                promise.setFailure(cause);
            } else {
                promise.registered();
                doBind0(regFuture, channel, localAddress, promise);
            }
        });
        return promise;
    }
}
```

**Trigger**: called by `bind(localAddress)`.
**Return**: bind's `ChannelFuture`.
**Side effects**: none; orchestrates register-then-bind.
**Semantics**: NIO's registration is usually fast (just queuing `register0` onto EL thread), so `regFuture.isDone()` is typically true, taking the synchronous branch. The async branch uses `PendingRegistrationPromise` whose `registered()` is called before the listener fires, ensuring subsequent `bind` runs on a registered channel.

#### 4. `AB -> AB: initAndRegister()`

**Execution**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
final ChannelFuture initAndRegister() {
    Channel channel = null;
    try {
        channel = channelFactory.newChannel();                           // * → step 5
        init(channel);                                                    // * → step 8
    } catch (Throwable t) {
        if (channel != null) {
            channel.unsafe().closeForcibly();                            // created but init failed — force close
            return new DefaultChannelPromise(channel, GlobalEventExecutor.INSTANCE).setFailure(t);
        }
        return new DefaultChannelPromise(new FailedChannel(), GlobalEventExecutor.INSTANCE).setFailure(t);
    }

    final ChannelFuture regFuture = config().group().register(channel);   // * → Phase 4 step 1
    if (regFuture.cause() != null) {
        if (channel.isRegistered()) {
            channel.close();
        } else {
            channel.unsafe().closeForcibly();
        }
    }
    return regFuture;
}
```

**Trigger**: inside `doBind`.
**Return**: the register `ChannelFuture`.
**Side effects**: three steps executed (create, init, register).
**Semantics**: This is the core dispatch point of the bootstrap flow. The three steps are separated because:
- `newChannel()` runs on the user thread (reflective creation).
- `init(channel)` runs on the user thread to install `ChannelInitializer`, but `initChannel` actually fires only after the channel is registered (because `handlerAdded` requires the EL to trigger it).
- `register(channel)` hands the channel to the EL group; all subsequent actions run on the EL thread.
Exception handling: if `newChannel` throws (e.g., too many open files), `channel` is null and `FailedChannel` is used as a placeholder. If `init` throws, `closeForcibly` cleans up.

#### 5. `AB -> SSC: channelFactory.newChannel()`

**Execution**:
```java
// io/netty/channel/ReflectiveChannelFactory.java
@Override
public T newChannel() {
    try {
        return constructor.newInstance();                                 // * reflective call to NioServerSocketChannel()
    } catch (Throwable t) {
        throw new ChannelException("Unable to create Channel from class " + constructor.getDeclaringClass(), t);
    }
}
```

**Trigger**: `channelFactory.newChannel()` in `initAndRegister`.
**Return**: `NioServerSocketChannel` instance.
**Side effects**: none; just object creation.
**Semantics**: Reflection is used instead of `new NioServerSocketChannel()` so `AbstractBootstrap` does not depend on the concrete channel class. `newInstance()` calls the no-arg constructor, which is why `NioServerSocketChannel` must have a public no-arg ctor (otherwise `ReflectiveChannelFactory`'s constructor throws).

#### 6. `SSC -> SSC: newChannel() -> JDK ServerSocketChannel; configureBlocking(false)`

**Execution**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
public NioServerSocketChannel() {
    this(DEFAULT_SELECTOR_PROVIDER);                                      // = SelectorProvider.provider()
}
public NioServerSocketChannel(SelectorProvider provider) {
    this(provider, (SocketProtocolFamily) null);
}
public NioServerSocketChannel(SelectorProvider provider, SocketProtocolFamily family) {
    this(newChannel(provider, family));
}
private static ServerSocketChannel newChannel(SelectorProvider provider, SocketProtocolFamily family) {
    try {
        ServerSocketChannel channel =
                SelectorProviderUtil.newChannel(OPEN_SERVER_SOCKET_CHANNEL_WITH_FAMILY, provider, family);
        return channel == null ? provider.openServerSocketChannel() : channel;   // * JDK ServerSocketChannel.open()
    } catch (IOException e) {
        throw new ChannelException("Failed to open a socket.", e);
    }
}
```

**Trigger**: `newChannel()` reflectively calls `NioServerSocketChannel()`.
**Return**: JDK `ServerSocketChannel` instance (not bound yet).
**Side effects**: a JDK file descriptor is opened.
**Semantics**: `SelectorProviderUtil.newChannel` tries JDK 15+ `openServerSocketChannel(SocketProtocolFamily)` (for IPv4/IPv6 selection), and falls back to `provider.openServerSocketChannel()`. `DEFAULT_SELECTOR_PROVIDER = SelectorProvider.provider()` is the JVM default — typically `WindowsSelectorProvider` on Windows or `KQueueProvider`/`EPollProvider` on Mac/Linux.

#### 7. `SSC -> AN: super(null, ch, OP_ACCEPT) — store ch, readInterestOp`

**Execution**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
public NioServerSocketChannel(ServerSocketChannel channel) {
    super(null, channel, SelectionKey.OP_ACCEPT);                         // * pass JDK channel + OP_ACCEPT to parent
    config = new NioServerSocketChannelConfig(this, javaChannel().socket());
}

// io/netty/channel/nio/AbstractNioChannel.java
protected AbstractNioChannel(Channel parent, SelectableChannel ch, int readOps) {
    this(parent, ch, NioIoOps.valueOf(readOps));                          // OP_ACCEPT(16) -> NioIoOps.ACCEPT
}

protected AbstractNioChannel(Channel parent, SelectableChannel ch, NioIoOps readOps) {
    super(parent);                                                        // * AbstractChannel ctor — creates pipeline
    this.ch = ch;                                                        // * store JDK ServerSocketChannel
    this.readInterestOp = ObjectUtil.checkNotNull(readOps, "readOps").value;   // * store 16
    this.readOps = readOps;                                              // * store NioIoOps.ACCEPT
    try {
        ch.configureBlocking(false);                                     // * must be non-blocking for selector
    } catch (IOException e) {
        try {
            ch.close();
        } catch (IOException e2) {
            logger.warn("Failed to close a partially initialized socket.", e2);
        }
        throw new ChannelException("Failed to enter non-blocking mode.", e);
    }
}
```

**Trigger**: `NioServerSocketChannel(ServerSocketChannel channel)` constructor calls `super(null, channel, SelectionKey.OP_ACCEPT)`.
**Return**: none (constructor).
**Side effects**:
- `AbstractNioChannel.ch = JDK ServerSocketChannel` (later returned by `javaChannel()`)
- `AbstractNioChannel.readInterestOp = 16` (OP_ACCEPT int value)
- `AbstractNioChannel.readOps = NioIoOps.ACCEPT` (enum version for 4.2's `registration.submit(...)`)
- JDK channel set to non-blocking mode
- `AbstractChannel` parent constructor created `ChannelPipeline` (`pipeline` field)
**Semantics**: **Key design**: `OP_ACCEPT` is only **stored**, not used yet. The actual write to JDK `SelectionKey` happens in Phase 5's `doBeginRead -> addAndSubmit -> key.interestOps(OP_ACCEPT)`. This is because registration uses `interestOps=0` (Phase 4); listening to `OP_ACCEPT` before the channel is bound or pipeline is ready would cause issues. So Netty uses two steps: register without listening, then submit read ops on `channelActive` after bind. `configureBlocking(false)` must be called before registering to a selector, otherwise JDK throws `IllegalBlockingModeException`.

#### 8. `AB -> SB: init(channel)` → `SB -> PL: addLast(ChannelInitializer)`

**Execution**:
```java
// io/netty/bootstrap/ServerBootstrap.java
void init(Channel channel) throws Throwable {
    setChannelOptions(channel, newOptionsArray(), logger);               // apply user options
    setAttributes(channel, newAttributesArray());                         // apply user attrs

    ChannelPipeline p = channel.pipeline();

    // Snapshot current childGroup/childHandler/childOptions/childAttrs as local variables
    // to prevent later user changes from affecting this in-flight bind
    final EventLoopGroup currentChildGroup = childGroup;
    final ChannelHandler currentChildHandler = childHandler;
    final Entry<ChannelOption<?>, Object>[] currentChildOptions = newOptionsArray(childOptions);
    final Entry<AttributeKey<?>, Object>[] currentChildAttrs = newAttributesArray(childAttrs);
    final Collection<ChannelInitializerExtension> extensions = getInitializerExtensions();

    p.addLast(new ChannelInitializer<Channel>() {                         // * install ChannelInitializer (pending)
        @Override
        public void initChannel(final Channel ch) {
            final ChannelPipeline pipeline = ch.pipeline();
            ChannelHandler handler = config.handler();
            if (handler != null) {
                pipeline.addLast(handler);                                // server-channel-level handler, if any
            }

            ch.eventLoop().execute(new Runnable() {                      // * async-add ServerBootstrapAcceptor
                @Override
                public void run() {
                    pipeline.addLast(new ServerBootstrapAcceptor(
                            ch, currentChildGroup, currentChildHandler, currentChildOptions, currentChildAttrs,
                            extensions));
                }
            });
        }
    });
}
```

**Trigger**: `init(channel)` in `initAndRegister`.
**Return**: none.
**Side effects**:
- `option` and `attr` applied to channel (`setChannelOptions`, `setAttributes`)
- A `ChannelInitializer` added to the pipeline — but its `initChannel` does **not** run yet; it fires only when the channel is registered to an EventLoop and `pipeline.invokeHandlerAddedIfNeeded()` triggers `handlerAdded`
**Semantics**: `ChannelInitializer` is a special `ChannelInboundHandler` whose `handlerAdded` callback calls `initChannel`, then **removes itself**. This is why it must be installed before registration but can run user code after registration. `ServerBootstrapAcceptor` uses `eventLoop().execute(...)` instead of direct `addLast` to ensure:
- It's added after user's `config.handler()` (server-channel-level handler)
- It's added after `initChannel` returns and `handlerAdded` completes — avoiding nested pipeline modification during `invokeHandlerAddedIfNeeded`

#### 9. `AB -> BG: group().register(channel)` → `BG -> EL: chooser.next().register(channel)`

**Execution**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
// at the end of initAndRegister
final ChannelFuture regFuture = config().group().register(channel);

// config().group() returns ServerBootstrap.group, i.e. boss
// boss.register(channel) chain:
//   MultiThreadIoEventLoopGroup doesn't override register(Channel); inherits from MultithreadEventLoopGroup:
//     public ChannelFuture register(Channel channel) {
//         return next().register(channel);    // next() picks a boss loop via chooser
//     }
//   next() returns a SingleThreadIoEventLoop; call its register(channel)

// io/netty/channel/SingleThreadEventLoop.java
@Override
public ChannelFuture register(Channel channel) {
    return register(new DefaultChannelPromise(channel, this));
}

@Override
public ChannelFuture register(final ChannelPromise promise) {
    ObjectUtil.checkNotNull(promise, "promise");
    promise.channel().unsafe().register(this, promise);                   // * → Phase 4 step 1
    return promise;
}
```

**Trigger**: end of `initAndRegister`.
**Return**: `ChannelFuture`, set to success on register completion.
**Side effects**: none; hands the channel to the EventLoop.
**Semantics**: `chooser.next()` picks a boss loop round-robin. `DefaultChannelPromise(channel, this)` associates the channel with the EventLoop as the registration future. `unsafe().register(this, promise)` is the key call that binds the channel to the EventLoop — entering Phase 4.

### Phase end state

| Field / resource | State |
|---|---|
| `NioServerSocketChannel.ch` | JDK `ServerSocketChannel` (open, non-blocking, not bound) |
| `AbstractNioChannel.readInterestOp` | `SelectionKey.OP_ACCEPT` (16), stored but unused |
| `AbstractNioChannel.readOps` | `NioIoOps.ACCEPT`, stored but unused |
| `AbstractNioChannel.registration` | null (not registered yet) |
| `channel.pipeline()` | contains a pending `ChannelInitializer` |
| `channel.eventLoop` | null (not bound yet) |

---

## Phase 4: register to EventLoop & Selector

### Phase overview

- **Start**: `AbstractUnsafe.register(this, promise)` is called; the channel is about to bind to the EventLoop.
- **End**: JDK `SelectionKey` is created and lives on the boss selector with `interestOps=0`; pipeline fires `channelRegistered`, but `channelActive` is not fired (channel not bound yet).
- **Key actions**:
  1. Bind the channel to the EventLoop; serialize onto the EL thread (if not already on it).
  2. `register0` calls `doRegister`, which passes `AbstractNioUnsafe` (acting as `IoHandle`) to `IoEventLoop.register`.
  3. `NioIoHandler.register` creates `DefaultNioRegistration`, calling JDK `SelectableChannel.register(selector, 0, this)`.
  4. After registration, `register0`'s listener fires `invokeHandlerAddedIfNeeded` (runs `ChannelInitializer.initChannel`) and `fireChannelRegistered`.
- **Thread switch**: steps 1-2 may run on the user thread; from step 3 onward, on the EL thread.

### Trace

#### 1. `EL -> AU: unsafe().register(this, promise)`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
public final void register(EventLoop eventLoop, final ChannelPromise promise) {
    ObjectUtil.checkNotNull(eventLoop, "eventLoop");
    if (isRegistered()) {
        promise.setFailure(new IllegalStateException("registered to an event loop already"));
        return;
    }
    if (!isCompatible(eventLoop)) {
        promise.setFailure(
                new IllegalStateException("incompatible event loop type: " + eventLoop.getClass().getName()));
        return;
    }

    AbstractChannel.this.eventLoop = eventLoop;                           // * channel permanently bound to this boss thread

    // Clear cached executors on pipeline contexts (prevents prior registration leftovers)
    AbstractChannelHandlerContext context = pipeline.tail;
    do {
        context.contextExecutor = null;
        context = context.prev;
    } while (context != null);

    if (eventLoop.inEventLoop()) {
        register0(promise);                                               // * → step 3
    } else {
        try {
            eventLoop.execute(new Runnable() {
                @Override
                public void run() {
                    register0(promise);                                   // * serialize onto EL thread, → step 3
                }
            });
        } catch (Throwable t) {
            logger.warn(
                    "Force-closing a channel whose registration task was not accepted by an event loop: {}",
                    AbstractChannel.this, t);
            closeForcibly();
            closeFuture.setClosed();
            safeSetFailure(promise, t);
        }
    }
}
```

**Trigger**: `SingleThreadEventLoop.register(channel)` calls `promise.channel().unsafe().register(this, promise)`.
**Return**: none; notified via promise.
**Side effects**:
- `AbstractChannel.eventLoop = eventLoop` (permanent binding)
- Clear `ChannelHandlerContext.contextExecutor` on all pipeline contexts (prevents leftovers from prior registrations)
**Semantics**: Two key designs:
1. **EventLoop binding is permanent** — once a channel is bound to an EL, all subsequent operations run on that EL thread, no synchronization needed. This is the core of Netty's lock-free design.
2. **Thread switch point** — if the current thread is not the EL thread (common, user thread calling `bind`), take the `else` branch with `eventLoop.execute(...)`. This `execute` is also **the lazy-start trigger for the EL thread** — `SingleThreadEventExecutor.execute` checks `state == ST_NOT_STARTED` and starts the thread if so, entering `SingleThreadIoEventLoop.run()` main loop (see Phase 6 step 1). If `execute` throws (e.g., thread limit exceeded), `closeForcibly` force-closes and the promise fails.

#### 2. `AU -> AU: assign eventLoop field; if inEventLoop: register0; else: execute(register0)`

**Note**: see step 1's code. **This is the key handoff from the user thread to the EL thread.**

#### 3. `AU -> AU: register0(promise)`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void register0(ChannelPromise promise) {
    // The channel could have been closed between execute submitting the task and the task actually running
    if (!promise.setUncancellable() || !ensureOpen(promise)) {
        return;
    }

    ChannelPromise registerPromise = newPromise();
    boolean firstRegistration = neverRegistered;
    registerPromise.addListener(future -> {
        if (future.isSuccess()) {
            neverRegistered = false;
            registered = true;

            // Must invoke handlerAdded before notifying the promise —
            // user listeners may fire events through the pipeline as soon as the promise succeeds
            pipeline.invokeHandlerAddedIfNeeded();                       // * → step 12

            safeSetSuccess(promise);
            pipeline.fireChannelRegistered();                            // * fire channelRegistered

            if (isActive()) {                                            // not bound yet -> isActive()=false
                if (firstRegistration) {
                    pipeline.fireChannelActive();                       // * skipped (condition not met)
                } else if (config().isAutoRead()) {
                    beginRead();
                }
            }
        } else {
            close(newPromise());
            closeFuture.setClosed();
            safeSetFailure(promise, future.cause());
        }
    });
    doRegister(registerPromise);                                         // * → step 4
}
```

**Trigger**: step 1 calls `register0(promise)` directly (on EL thread) or via `execute(() -> register0(promise))`.
**Return**: none; notified via `registerPromise`'s listener.
**Side effects**:
- Creates `registerPromise` as the callback carrier for `doRegister`
- `firstRegistration = neverRegistered` (true at this point)
- Attaches listener: after `doRegister` succeeds, runs `invokeHandlerAddedIfNeeded`, `fireChannelRegistered`, and possibly `fireChannelActive`
**Semantics**: `register0` separates "registration" from "event firing":
- `doRegister` only does the one thing — associating the channel with the selector — and notifies via `registerPromise`.
- The listener fires after `doRegister` succeeds, responsible for firing pipeline events.
- **Order matters**: `invokeHandlerAddedIfNeeded` first (runs `ChannelInitializer.initChannel`, queuing `ServerBootstrapAcceptor` into the pipeline), then `safeSetSuccess(promise)` (at which point user listeners may fire pipeline events — handlers must be ready), then `fireChannelRegistered`.
- `isActive()` is false here (not bound), so `fireChannelActive` is skipped. Phase 5's `bind` will fire it once `isActive()` becomes true.

#### 4. `AU -> AN: doRegister(registerPromise)`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
@SuppressWarnings("unchecked")
@Override
protected void doRegister(ChannelPromise promise) {
    assert registration == null;
    ((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())    // * unsafe acts as IoHandle, → step 5
        .addListener(f -> {
            if (f.isSuccess()) {
                registration = (IoRegistration) f.getNow();              // * store registration handle
                promise.setSuccess();                                    // triggers register0's listener
            } else {
                promise.setFailure(f.cause());
            }
        });
}
```

**Trigger**: `register0` calls `doRegister(registerPromise)`.
**Return**: none; `promise.setSuccess()` triggers `register0`'s listener.
**Side effects**:
- Passes `AbstractNioUnsafe` (= `unsafe()`) as `IoHandle` to `IoEventLoop.register`
- Attaches listener: on success, stores `registration` field; sets promise to success
**Semantics**: **This is the key of the 4.2 IoHandle abstraction.** `AbstractNioUnsafe` simultaneously implements `NioUnsafe` (the channel's Unsafe view) and `NioIoHandle` (a registrable view for `IoEventLoop`). `NioIoHandle.selectableChannel()` returns the JDK `SelectableChannel` held by the channel (see step 5). This way `IoEventLoop.register` doesn't need to touch the channel directly — it gets the `SelectableChannel` via the `IoHandle` interface and hands it to `IoHandler`. This decoupling lets the same `IoEventLoop` implementation host different IO strategies (NIO/Epoll/IoUring).

#### 5. `AN -> EL: ((IoEventLoop) eventLoop).register((AbstractNioUnsafe) unsafe())`

**Execution** (`AbstractNioUnsafe`'s `selectableChannel` impl):
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
protected abstract class AbstractNioUnsafe extends AbstractUnsafe implements NioUnsafe, NioIoHandle {
    @Override
    public SelectableChannel selectableChannel() {
        return ch();                                                     // = javaChannel() = AbstractNioChannel.ch
    }

    @Override
    public final SelectableChannel ch() {
        return javaChannel();
    }

    // NioIoHandle.handle — called back by NioIoHandler when selector fires events for this registration
    @Override
    public void handle(IoRegistration registration, IoEvent event) {
        // see Phase 6 step 8
    }
    ...
}
```

**Trigger**: `doRegister` calls `((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())`.
**Return**: `Future<IoRegistration>`, set to success on registration completion.
**Side effects**: none; passes `AbstractNioUnsafe` as `IoHandle` to `IoEventLoop`.
**Semantics**: `IoEventLoop.register(IoHandle handle)` is a method on the `IoEventLoop` interface, different from `EventLoopGroup.register(Channel)` — the latter binds a channel to an EL; the former binds any `IoHandle` (could be a channel or any other SelectableChannel) to the EL. `AbstractNioUnsafe` is both the channel's Unsafe and a `NioIoHandle` — one object, two views.

#### 6. `EL -> EL: registerForIo0(handle, promise)`

**Execution**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
public final Future<IoRegistration> register(final IoHandle handle) {
    Promise<IoRegistration> promise = newPromise();
    if (inEventLoop()) {
        registerForIo0(handle, promise);                                 // * on EL thread — call directly
    } else {
        execute(() -> registerForIo0(handle, promise));                 // otherwise serialize onto EL thread
    }
    return promise;
}

private void registerForIo0(final IoHandle handle, Promise<IoRegistration> promise) {
    assert inEventLoop();
    final IoRegistration registration;
    try {
        registration = ioHandler.register(handle);                       // * → step 7
    } catch (Exception e) {
        promise.setFailure(e);
        return;
    }
    numRegistrations.incrementAndGet();
    promise.setSuccess(new IoRegistrationWrapper(registration));         // * triggers doRegister's addListener
}
```

**Trigger**: inside `IoEventLoop.register(handle)`.
**Return**: none; `promise.setSuccess` notifies asynchronously.
**Side effects**: `numRegistrations` increments (used by `canSuspend` to check whether the EL has any channels).
**Semantics**: This layer only forwards from EventLoop to `ioHandler`; the EventLoop manages the promise and the counter. `IoRegistrationWrapper` is an inner class wrapping `IoRegistration` as the `Future` result. `inEventLoop()` check avoids thread switch — called from `doRegister`, already on EL thread, so `registerForIo0` is called directly.

#### 7. `EL -> NH: ioHandler.register(handle)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public IoRegistration register(IoHandle handle)
        throws Exception {
    NioIoHandle nioHandle = nioHandle(handle);                          // type check
    NioIoOps ops = NioIoOps.NONE;                                        // * initial interestOps = 0
    boolean selected = false;
    for (;;) {
        try {
            IoRegistration registration =
                    new DefaultNioRegistration(executor, nioHandle, ops, unwrappedSelector());   // * → steps 8-9
            handle.registered();                                         // callback to NioIoHandle.registered
            return registration;
        } catch (CancelledKeyException e) {
            // A previously cancelled key may still be cached in the selector — selectNow to clear, then retry
            if (!selected) {
                selectNow();
                selected = true;
            } else {
                throw e;
            }
        }
    }
}
```

**Trigger**: `registerForIo0` calls `ioHandler.register(handle)`.
**Return**: `IoRegistration` (actually `DefaultNioRegistration`).
**Side effects**:
- Initial `ops = NioIoOps.NONE` (0), no events watched
- On `CancelledKeyException` (a JDK bug), `selectNow` clears and retries once
**Semantics**: **Why initial `interestOps=0`**: when the channel is registered to the selector, the pipeline is not ready yet (`invokeHandlerAddedIfNeeded` hasn't run). If `OP_ACCEPT` is watched now, new connections would be accepted but the pipeline may not be ready to handle them. So Netty uses two steps: register without listening, then submit `OP_ACCEPT` on `channelActive -> doBeginRead` in Phase 5. This is a 4.1 and 4.2 design; 4.2 just expresses it as `registration.submit(NioIoOps)`.

#### 8. `NH -> NH: new DefaultNioRegistration(executor, handle, NONE, unwrappedSelector)`

**Note**: `DefaultNioRegistration` constructor calls `javaChannel().register(selector, 0, this)` — see step 9.

#### 9. `NH -> JDK: javaChannel().register(selector, 0, registration) — JDK SelectionKey created`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
final class DefaultNioRegistration implements IoRegistration {
    private final AtomicBoolean canceled = new AtomicBoolean();
    private final NioIoHandle handle;
    private volatile SelectionKey key;

    DefaultNioRegistration(ThreadAwareExecutor executor, NioIoHandle handle, NioIoOps initialOps, Selector selector)
            throws IOException {
        this.handle = handle;
        key = handle.selectableChannel().register(selector, initialOps.value, this);   // * JDK SelectionKey created
    }

    @Override
    public boolean isValid() {
        return !canceled.get() && key.isValid();
    }

    @Override
    public long submit(IoOps ops) {
        if (!isValid()) return -1;
        int v = cast(ops).value;
        key.interestOps(v);                                              // * modify interestOps (used in Phase 5/7)
        return v;
    }

    @Override
    public boolean cancel() {
        if (!canceled.compareAndSet(false, true)) return false;
        key.cancel();                                                    // * JDK key.cancel() (used in Phase 8)
        cancelledKeys++;
        if (cancelledKeys >= CLEANUP_INTERVAL) {
            cancelledKeys = 0;
            needsToSelectAgain = true;
        }
        handle.unregistered();
        return true;
    }

    void handle(int ready) {
        if (!isValid()) return;
        handle.handle(this, NioIoOps.eventOf(ready));                    // * → Phase 6 step 8
    }
    ...
}
```

**Trigger**: `NioIoHandler.register` calls `new DefaultNioRegistration(...)`.
**Return**: `DefaultNioRegistration` instance.
**Side effects**: **JDK `SelectionKey` created and lives on the selector**.
- `key` field points to this SelectionKey
- attachment is `this` (DefaultNioRegistration itself) — `processSelectedKey` retrieves it via `k.attachment()` later
**Semantics**: This line is the ultimate endpoint of the registration flow. Three parameters:
- `selector`: the JDK `Selector` owned by this boss thread
- `initialOps.value` = 0
- `this` (attachment): DefaultNioRegistration itself
`SelectableChannel.register` is the standard JDK NIO API; it requires the channel to be in non-blocking mode (already set in Phase 2-3 step 7). The returned `SelectionKey` is the handle for later `interestOps` modifications and cancellation.

#### 10. `NH --> EL: IoRegistration` → `EL --> AN: Future<IoRegistration> success`

**Execution** (back in `registerForIo0`):
```java
registration = ioHandler.register(handle);                              // steps 7-9 done
numRegistrations.incrementAndGet();
promise.setSuccess(new IoRegistrationWrapper(registration));           // * triggers doRegister's addListener
```

**Trigger**: after `ioHandler.register` returns.
**Return**: none; `promise.setSuccess` triggers `doRegister`'s `addListener`.
**Side effects**: `numRegistrations++`, promise set to success.
**Semantics**: Wraps `DefaultNioRegistration` as `IoRegistrationWrapper` (an `IoRegistration` impl) as the Future's result.

#### 11. `AN -> AN: registration = ...; registerPromise.setSuccess()`

**Execution** (doRegister's listener fires):
```java
.addListener(f -> {
    if (f.isSuccess()) {
        registration = (IoRegistration) f.getNow();                      // * stored on AbstractNioChannel.registration
        promise.setSuccess();                                            // * triggers register0's listener (→ step 12)
    } else {
        promise.setFailure(f.cause());
    }
});
```

**Trigger**: `registerForIo0` calls `promise.setSuccess`.
**Return**: none; `promise.setSuccess` triggers `register0`'s listener.
**Side effects**: `AbstractNioChannel.registration = IoRegistrationWrapper(DefaultNioRegistration)`. Subsequent `addAndSubmit`, `removeAndSubmit`, `doDeregister` access the registration via this field.
**Semantics**: `f.getNow()` retrieves the `IoRegistrationWrapper`, cast to `IoRegistration` and stored. `AbstractNioChannel.registration` is `volatile` because `doDeregister` (on the EL thread) and queries like `isValid` may be cross-thread.

#### 12. `AU -> PL: invokeHandlerAddedIfNeeded() — triggers ChannelInitializer.initChannel`

**Execution** (register0's listener fires):
```java
// register0's listener
pipeline.invokeHandlerAddedIfNeeded();                                  // * triggers handlerAdded -> ChannelInitializer.initChannel
```

```java
// io/netty/channel/ChannelInitializer.java (excerpt)
public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
    if (ctx.executor() == null) {
        // Not registered to an EventLoop yet — don't run initChannel here
        return;
    }
    initChannel(ctx.channel());                                          // * runs user's init code
    // ...
    ctx.pipeline().remove(this);                                         // self-removal
}
```

```java
// The ChannelInitializer installed in ServerBootstrap.init
public void initChannel(final Channel ch) {
    final ChannelPipeline pipeline = ch.pipeline();
    ChannelHandler handler = config.handler();
    if (handler != null) {
        pipeline.addLast(handler);                                      // server-channel-level handler
    }

    ch.eventLoop().execute(new Runnable() {                             // * async-add ServerBootstrapAcceptor
        @Override
        public void run() {
            pipeline.addLast(new ServerBootstrapAcceptor(
                    ch, currentChildGroup, currentChildHandler, currentChildOptions, currentChildAttrs,
                    extensions));
        }
    });
}
```

**Trigger**: `register0`'s listener calls `invokeHandlerAddedIfNeeded`.
**Return**: none.
**Side effects**:
- `handlerAdded` fired on all pipeline handlers; `ChannelInitializer` runs `initChannel`, then self-removes
- `initChannel` installs `config.handler()` (if any), and queues `ServerBootstrapAcceptor` via `eventLoop().execute(...)`
**Semantics**: `invokeHandlerAddedIfNeeded` is the key hook for pipeline handlers — only after the channel is registered to an EL do the pipeline's handlers "activate". `ChannelInitializer` uses this hook: install before registration, then `handlerAdded` fires `initChannel` to run user code, then self-remove (so it doesn't block later `channelRead`). `ServerBootstrapAcceptor` uses `execute` queueing to be added after `initChannel` returns — avoiding nested pipeline modification during the `handlerAdded` chain.

#### 13. `AU -> PL: fireChannelRegistered()`

**Execution**:
```java
// register0's listener
safeSetSuccess(promise);
pipeline.fireChannelRegistered();                                       // * fire channelRegistered inbound down the pipeline
```

**Trigger**: register0's listener.
**Return**: none.
**Side effects**: `channelRegistered` event propagates inbound down the pipeline; each `ChannelInboundHandler.channelRegistered` is called.
**Semantics**: User handlers can do post-registration initialization in `channelRegistered` (e.g., establish DB connections, load config). Note the channel is not bound yet; `isActive()` is false.

#### 14. note: `isActive() == false`, channelActive NOT fired here

**Execution**:
```java
// register0's listener
if (isActive()) {                                                       // not bound yet -> isActive()=false
    if (firstRegistration) {
        pipeline.fireChannelActive();                                   // * skipped (condition not met)
    } else if (config().isAutoRead()) {
        beginRead();
    }
}
```

**Note**: `isActive()` is false here (`NioServerSocketChannel.isActive()` = `isOpen() && javaChannel().socket().isBound()`, channel not bound). `channelActive` fires only in Phase 5 step 6's `AbstractUnsafe.bind`, after bind succeeds and `isActive()` becomes true.

### Phase end state

| Field / resource | State |
|---|---|
| `AbstractChannel.eventLoop` | boss loop (permanent binding) |
| `AbstractNioChannel.registration` | `IoRegistrationWrapper(DefaultNioRegistration)` |
| JDK `SelectionKey` | created, lives on boss selector, `interestOps=0` |
| `SelectionKey.attachment` | `DefaultNioRegistration` itself |
| `ChannelPipeline` | `ChannelInitializer` ran and self-removed; `ServerBootstrapAcceptor` queued to be added |
| `neverRegistered` | false |
| `registered` | true |
| `isActive()` | false (not bound) |
| EventLoop worker thread | started, running `SingleThreadIoEventLoop.run()` main loop (Phase 6) |

---

## Phase 5: bind + channelActive

### Phase overview

- **Start**: `doBind` sees `regFuture.isDone() == true`, calls `doBind0`.
- **End**: server socket is bound to port 8080, `SelectionKey.interestOps == OP_ACCEPT`, selector is watching for accepts.
- **Key actions**:
  1. `doBind0` serializes the bind task onto the EL thread.
  2. `AbstractUnsafe.bind` calls `doBind` (JDK `ServerSocket.bind`); `isActive()` becomes true.
  3. `fireChannelActive` propagates inbound to the head context, which calls `beginRead` → `doBeginRead`.
  4. `doBeginRead` submits `OP_ACCEPT` to the selector via `addAndSubmit(readOps)`.
- **Thread switch**: step 1 submits on the user thread; from step 2 onward, on the EL thread.

### Trace

#### 1. `AB -> EL: doBind0 -> execute(() -> channel.bind(localAddress, promise))`

**Execution**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
private static void doBind0(
        final ChannelFuture regFuture, final Channel channel,
        final SocketAddress localAddress, final ChannelPromise promise) {

    channel.eventLoop().execute(new Runnable() {                          // * serialize bind onto EL thread
        @Override
        public void run() {
            if (regFuture.isSuccess()) {
                channel.bind(localAddress, promise).addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
            } else {
                promise.setFailure(regFuture.cause());
            }
        }
    });
}
```

**Trigger**: `doBind` calls `doBind0` when `regFuture.isDone()` is true.
**Return**: none; notified via promise.
**Side effects**: submits the `channel.bind` task to the EL thread.
**Semantics**: `channel.eventLoop()` returns the boss loop bound in Phase 4 step 1. `execute` serializes the bind task onto the EL thread, ensuring `doBind` runs on the EL thread (avoiding JDK `ServerSocket.bind` multithreading issues). `CLOSE_ON_FAILURE` listener: if bind fails, automatically close the channel. `channel.bind(...)` flows outbound through the pipeline (through user handlers' `bind` methods), eventually calling `unsafe.bind`.

#### 2. `EL -> AU: unsafe().bind(localAddress, promise)`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void bind(final SocketAddress localAddress, final ChannelPromise promise) {
    assertEventLoop();                                                   // assert on EL thread

    if (!promise.setUncancellable() || !ensureOpen(promise)) {
        return;
    }

    // See: https://github.com/netty/netty/issues/576
    // SO_BROADCAST warning (not relevant for normal TCP bind)
    if (Boolean.TRUE.equals(config().getOption(ChannelOption.SO_BROADCAST)) &&
        localAddress instanceof InetSocketAddress &&
        !((InetSocketAddress) localAddress).getAddress().isAnyLocalAddress() &&
        !PlatformDependent.isWindows() && !PlatformDependent.maybeSuperUser()) {
        logger.warn("A non-root user can't receive a broadcast packet ...");
    }

    boolean wasActive = isActive();                                      // * false (not bound yet)
    try {
        doBind(localAddress);                                            // * → step 3
    } catch (Throwable t) {
        safeSetFailure(promise, t);
        closeIfClosed();
        return;
    }

    if (!wasActive && isActive()) {                                      // * became active after bind
        invokeLater(new Runnable() {
            @Override
            public void run() {
                pipeline.fireChannelActive();                            // * → step 6
            }
        });
    }

    safeSetSuccess(promise);
}
```

**Trigger**: pipeline propagates `bind` outbound to the head context, which calls `unsafe.bind`.
**Return**: none; notified via promise.
**Side effects**:
- `wasActive` records pre-bind active state (false)
- After successful bind, if state changed from inactive to active, `invokeLater` queues `fireChannelActive`
**Semantics**: `assertEventLoop()` ensures `bind` runs on the EL thread. Comparing `wasActive` and `isActive()` decides whether to fire `channelActive` — this is the channel state machine: `inactive → active` fires the event, avoiding duplicates. `invokeLater` rather than direct `fireChannelActive` because we're in the `bind` call stack; firing directly could call user handlers before `bind` fully returns. `invokeLater` queues the fire onto the EL, ensuring `bind` returns before fire.

#### 3. `AU -> SSC: doBind(localAddress) — javaChannel().bind(addr, backlog)`

**Execution**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected void doBind(SocketAddress localAddress) throws Exception {
    javaChannel().bind(localAddress, config.getBacklog());               // * JDK ServerSocket.bind(addr, backlog)
}
```

**Trigger**: `AbstractUnsafe.bind` calls `doBind(localAddress)`.
**Return**: none.
**Side effects**: **JDK `ServerSocket` is bound to port 8080**, ready to accept connections (but the selector isn't watching `OP_ACCEPT` yet).
**Semantics**: `config.getBacklog()` is the connection queue length configured via `ServerBootstrap.option(ChannelOption.SO_BACKLOG, ...)`; it's the second argument to JDK `ServerSocket.bind(addr, backlog)`. Backlog determines the total length of SYN queue + accept queue.

#### 4. `AU -> PL: fireChannelBound()`

**Note**: `AbstractUnsafe.bind` doesn't explicitly fire `channelBound` (in 4.x, the `channelBound` event has been merged into the outbound `bind` operation's return). This step in the puml represents the semantic point of "bind completed".

#### 5. `AU -> AU: wasActive=false -> isActive()=true`

**Execution**:
```java
// NioServerSocketChannel.isActive()
@Override
public boolean isActive() {
    // As java.nio.ServerSocketChannel.isBound() will continue to return true even after the channel was closed
    // we will also need to check if it is open.
    return isOpen() && javaChannel().socket().isBound();                // * returns true after bind
}
```

**Note**: after bind succeeds, `isOpen()` is true, `isBound()` is true, `isActive()` returns true.

#### 6. `AU -> PL: fireChannelActive()`

**Execution**:
```java
// AbstractUnsafe.bind
if (!wasActive && isActive()) {
    invokeLater(new Runnable() {
        @Override
        public void run() {
            pipeline.fireChannelActive();                                // * propagates inbound down the pipeline
        }
    });
}
```

**Trigger**: `AbstractUnsafe.bind` sees `wasActive != isActive()`.
**Return**: none.
**Side effects**: `channelActive` event propagates inbound down the pipeline; each `ChannelInboundHandler.channelActive` is called.
**Semantics**: `channelActive` is a key event in the channel state machine — the channel is fully ready for IO. The pipeline's head context, upon receiving `channelActive`, calls `channel.beginRead()` (next step), triggering the read ops submission.

#### 7. `PL -> AU: head.channelActive -> beginRead()`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void beginRead() {
    assertEventLoop();

    try {
        doBeginRead();                                                   // * → step 8
    } catch (final Exception e) {
        invokeLater(new Runnable() {
            @Override
            public void run() {
                pipeline.fireExceptionCaught(e);
            }
        });
        close(voidPromise());
    }
}
```

**Trigger**: the head context calls `channel.beginRead()` in `channelActive`.
**Return**: none.
**Side effects**: none; just calls `doBeginRead`.
**Semantics**: The head context is the pipeline's "system" handler; on `channelActive`, it automatically calls `beginRead` so the channel starts watching read events. This way users don't need to manually call `read()` in each handler's `channelActive`. With `autoRead` defaulting to true, reading always starts automatically.

#### 8. `AU -> AN: doBeginRead()`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
@Override
protected void doBeginRead() throws Exception {
    // Channel.read() or ChannelHandlerContext.read() was called
    IoRegistration registration = this.registration;
    if (registration == null || !registration.isValid()) {
        return;
    }

    readPending = true;

    addAndSubmit(readOps);                                                // * submit OP_ACCEPT
}
```

**Trigger**: `AbstractUnsafe.beginRead` calls `doBeginRead`.
**Return**: none.
**Side effects**: `readPending = true`, marking a pending read.
**Semantics**: `readOps` is `NioIoOps.ACCEPT` stored during `AbstractNioChannel` construction (see Phase 2-3 step 7). `addAndSubmit` submits it to the registration so the selector watches `OP_ACCEPT`. If the registration is invalid (channel closed), return directly.

#### 9. `AN -> NH: registration.submit(OP_ACCEPT) — addAndSubmit(readOps)`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // currently 0
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // 0 | OP_ACCEPT = OP_ACCEPT
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

**Trigger**: `doBeginRead` calls `addAndSubmit(readOps)`.
**Return**: none.
**Side effects**: no field changes; computes new ops and submits to registration.
**Semantics**: `selectionKey().interestOps()` returns current ops (0 here). `addOps.isIncludedIn(interestOps)` checks if already included (avoiding duplicate submit). `NioIoOps.valueOf(interestOps).with(addOps)` computes new ops = `0 | OP_ACCEPT = OP_ACCEPT`. Then `registration().submit(...)` lands in `DefaultNioRegistration.submit`.

#### 10. `NH -> JDK: key.interestOps(OP_ACCEPT)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // * JDK key.interestOps(OP_ACCEPT)
    return v;
}
```

**Trigger**: `addAndSubmit` calls `registration().submit(...)`.
**Return**: the new ops value (`OP_ACCEPT` = 16).
**Side effects**: **JDK `SelectionKey.interestOps = OP_ACCEPT`**, the selector is now watching for accept events.
**Semantics**: `cast(ops).value` converts `NioIoOps` back to int (JDK API uses int for interestOps). `key.interestOps(v)` is the standard JDK NIO API, modifying the events the selector watches. From this moment, when the selector detects `OP_ACCEPT` ready during `select`, it adds this key to selectedKeys, which Phase 6's `processSelectedKeys` will handle.

### Phase end state

| Field / resource | State |
|---|---|
| JDK `ServerSocket` | bound to port 8080, backlog set |
| `isActive()` | true |
| JDK `SelectionKey.interestOps` | `OP_ACCEPT` (16) |
| `readPending` | true |
| pipeline state | `channelActive` fired, all handlers ready |
| user code | `b.bind(8080).sync()` returned; `f.channel().closeFuture().sync()` blocks waiting for close |

---

## Phase 6: accept loop

### Phase overview

- **Start**: EventLoop thread enters main loop `SingleThreadIoEventLoop.run()`.
- **End**: selector hits `OP_ACCEPT`, accepts a `NioSocketChannel`, registers it to a worker via `ServerBootstrapAcceptor`.
- **Key actions**:
  1. `SingleThreadIoEventLoop.run` loops between `runIo` and `runAllTasks`.
  2. `NioIoHandler.run` uses `selectStrategy` to decide select policy, calls `selector.select(timeout)`.
  3. `processSelectedKeys` iterates ready keys, calling `processSelectedKey` for each.
  4. `processSelectedKey` gets `DefaultNioRegistration` via attachment, calls `handle(readyOps)`.
  5. `DefaultNioRegistration.handle` calls `AbstractNioUnsafe.handle`, dispatching to `read()` based on ops.
  6. `NioMessageUnsafe.read` loops accept, passing `NioSocketChannel` to `ServerBootstrapAcceptor` via `fireChannelRead`.
  7. `ServerBootstrapAcceptor.channelRead` registers the child to a worker (replaying the Phase 4 chain).

### Trace

#### 1. note: EventLoop enters main loop — `SingleThreadIoEventLoop.run()`

**Execution**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
protected void run() {
    assert inEventLoop();
    ioHandler.initialize();                                              // NioIoHandler.initialize (no-op)
    do {
        runIo();                                                         // * → step 3
        if (isShuttingDown()) {
            ioHandler.prepareToDestroy();                                // cleanup before destroy
        }
        // Run queued tasks, up to maxTaskProcessingQuantumNs (default 1s)
        runAllTasks(maxTaskProcessingQuantumNs);                         // * run normal tasks (e.g., adding ServerBootstrapAcceptor)
    } while (!confirmShutdown() && !canSuspend());                       // * exit condition
}
```

**Trigger**: EventLoop thread enters after lazy-start (Phase 4 step 1's `execute` triggered it).
**Return**: none; thread runs until `confirmShutdown()` returns true or `canSuspend()` returns true.
**Side effects**: no field changes; loops IO and tasks.
**Semantics**: This is Netty's event loop pattern — IO and tasks alternate. `runIo` handles selector-ready events (which may produce new tasks, e.g., user code triggered by `fireChannelRead` after accept). `runAllTasks` runs queued normal tasks (e.g., those submitted via `eventLoop.execute(...)`). `maxTaskProcessingQuantumNs` limits task execution time per round, preventing IO starvation. `canSuspend()` in 4.2 checks `numRegistrations == 0` — suspending the thread when no channels are registered to save CPU.

#### 2. `loop until shutdown:`

**Note**: the main loop `do { ... } while (...)`.

#### 3. `EL -> NH: runIo() -> ioHandler.run(context)`

**Execution**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
protected int runIo() {
    assert inEventLoop();
    return ioHandler.run(context);                                        // * NioIoHandler.run
}
```

**Trigger**: main loop's `runIo()`.
**Return**: number of IO events handled.
**Side effects**: none; delegates to ioHandler.
**Semantics**: `context` is `IoHandlerContext`, created in `SingleThreadIoEventLoop`'s constructor, providing `canBlock()` (any tasks/scheduled tasks pending?), `delayNanos()` (delay until next scheduled task), etc., for ioHandler to decide select policy.

#### 4. `NH -> JDK: selectStrategy.calculateStrategy; selectNow() / select(timeout)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public int run(IoHandlerContext context) {
    int handled = 0;
    try {
        try {
            switch (selectStrategy.calculateStrategy(selectNowSupplier, !context.canBlock())) {
                case SelectStrategy.CONTINUE:
                    if (context.shouldReportActiveIoTime()) context.reportActiveIoTime(0);
                    return 0;
                case SelectStrategy.BUSY_WAIT:
                    // fall-through to SELECT since the busy-wait is not supported with NIO
                case SelectStrategy.SELECT:
                    select(context, wakenUp.getAndSet(false));            // * → step 4b
                    if (wakenUp.get()) selector.wakeup();
                    // fall through
                default:
            }
        } catch (IOException e) {
            rebuildSelector0();                                          // selector corrupted — rebuild
            handleLoopException(e);
            return 0;
        }

        cancelledKeys = 0;
        needsToSelectAgain = false;
        handled = processSelectedKeys();                                 // * → step 6
    } catch (Error e) { throw e; }
      catch (Throwable t) { handleLoopException(t); }
    return handled;
}
```

**Trigger**: `runIo` calls `ioHandler.run(context)`.
**Return**: number of IO events handled.
**Side effects**: none; calls select and processSelectedKeys.
**Semantics**: `selectStrategy.calculateStrategy` decides policy based on `selectNowSupplier` (an `IntSupplier` calling `selectNow()` returning ready key count) and `!context.canBlock()` (any pending tasks?):
- `CONTINUE`: don't block, return directly (no IO events, no tasks, idle spin)
- `BUSY_WAIT`: NIO doesn't support, falls through to SELECT
- `SELECT`: calls `select(context, oldWakenUp)` to block
`wakenUp` is an `AtomicBoolean` used to reduce `selector.wakeup()` calls (an expensive syscall). If `wakenUp.get()` is true (someone requested wakeup), call `selector.wakeup()` again to prevent a race condition where select might block.

#### 4b. `select(context, oldWakenUp)` internals

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — Select()
private void select(IoHandlerContext runner, boolean oldWakenUp) throws IOException {
    Selector selector = this.selector;
    try {
        int selectCnt = 0;
        long currentTimeNanos = System.nanoTime();
        final long delayNanos = runner.delayNanos(currentTimeNanos);     // delay until next scheduled task
        long selectDeadLineNanos = Long.MAX_VALUE;
        if (delayNanos != Long.MAX_VALUE) {
            selectDeadLineNanos = currentTimeNanos + runner.delayNanos(currentTimeNanos);
        }
        for (;;) {
            final long timeoutMillis;
            if (delayNanos != Long.MAX_VALUE) {
                long millisBeforeDeadline = millisBeforeDeadline(selectDeadLineNanos, currentTimeNanos);
                if (millisBeforeDeadline <= 0) {
                    if (selectCnt == 0) {
                        selector.selectNow();                            // past deadline — selectNow to drain ready keys
                        selectCnt = 1;
                    }
                    break;
                }
                timeoutMillis = millisBeforeDeadline;
            } else {
                timeoutMillis = 0;                                       // block without deadline
            }

            // If there are pending tasks, selectNow instead of blocking
            if (!runner.canBlock() && wakenUp.compareAndSet(false, true)) {
                selector.selectNow();
                selectCnt = 1;
                break;
            }

            int selectedKeys = selector.select(timeoutMillis);            // * JDK Selector.select(timeout)
            selectCnt++;

            // Exit if: ready keys, waken up, or pending tasks
            if (selectedKeys != 0 || oldWakenUp || wakenUp.get() || !runner.canBlock()) {
                break;
            }
            // Empty-spin bug detection (rebuildSelector) omitted here
            ...
        }
        ...
    } catch (...) { ... }
}
```

**Note**: `select` is one of Netty's most complex internal methods, handling:
- Scheduled task deadlines (selectNow when past deadline)
- selectNow instead of blocking when tasks are pending
- Selector empty-spin bug detection (rebuild selector after consecutive empty selects)
Here we focus on its final call to `selector.select(timeoutMillis)` — the standard JDK NIO API, blocking up to `timeoutMillis` for at least one channel to become ready.

#### 5. `JDK --> NH: readyKeys`

**Note**: selector returns the ready SelectionKey set. Since Phase 0-1 replaced `selectedKeys` with `SelectedSelectionKeySet`, the actual data lives in an array.

#### 6. `NH -> NH: processSelectedKeysOptimized()`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
private int processSelectedKeys() {
    if (selectedKeys != null) return processSelectedKeysOptimized();     // usually the optimized path
    return processSelectedKeysPlain(selector.selectedKeys());
}

private int processSelectedKeysOptimized() {
    int handled = 0;
    for (int i = 0; i < selectedKeys.size; ++i) {
        final SelectionKey k = selectedKeys.keys[i];
        selectedKeys.keys[i] = null;                                     // help GC
        processSelectedKey(k);                                          // * → step 7
        ++handled;
        if (needsToSelectAgain) {
            selectedKeys.reset(i + 1);                                   // clear remaining
            selectAgain();                                               // re-select
            i = -1;
        }
    }
    return handled;
}
```

**Trigger**: `NioIoHandler.run` calls `processSelectedKeys()`.
**Return**: number of keys handled.
**Side effects**: iterates the `selectedKeys.keys` array, calling `processSelectedKey` for each. `needsToSelectAgain` triggers a re-select (after too many cancels).
**Semantics**: `selectedKeys.size` is the number of ready keys. `keys[i] = null` helps GC because the key array is reused (the `SelectedSelectionKeySet` replaced in Phase 0-1); without nulling, it would hold references to already-processed keys. `needsToSelectAgain` is set true in `DefaultNioRegistration.cancel` when `cancelledKeys` exceeds `CLEANUP_INTERVAL`, forcing a re-select to clean the selector's internal cache.

#### 7. `NH -> NH: processSelectedKey(k) — registration.handle(readyOps)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
private void processSelectedKey(SelectionKey k) {
    final DefaultNioRegistration registration = (DefaultNioRegistration) k.attachment();   // * stored in Phase 4 step 9
    if (!registration.isValid()) {
        try {
            registration.handle.close();                                // invalid — close
        } catch (Exception e) {
            logger.debug("Exception during closing " + registration.handle, e);
        }
        return;
    }
    registration.handle(k.readyOps());                                  // * → step 8
}
```

**Trigger**: inside `processSelectedKeysOptimized`.
**Return**: none.
**Side effects**: none; gets attachment and calls `handle`.
**Semantics**: **This is the key to Netty's decoupling of channel and IO strategy.** The JDK `SelectionKey`'s attachment is the `DefaultNioRegistration` itself, stored in Phase 4 step 9. Netty doesn't hold a direct channel reference; instead, it accesses the channel indirectly via registration → handle → AbstractNioUnsafe → AbstractNioChannel. This allows 4.2 to use the same `processSelectedKey` code for NIO/Epoll/IoUring.

#### 8. `NH -> NAU: AbstractNioUnsafe.handle(registration, event)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
void handle(int ready) {
    if (!isValid()) return;
    handle.handle(this, NioIoOps.eventOf(ready));                        // * AbstractNioUnsafe.handle
}
```

```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public void handle(IoRegistration registration, IoEvent event) {
    try {
        NioIoEvent nioEvent = (NioIoEvent) event;
        NioIoOps nioReadyOps = nioEvent.ops();

        // 1. Handle CONNECT first (client connect complete; not relevant for server)
        if (nioReadyOps.contains(NioIoOps.CONNECT)) {
            removeAndSubmit(NioIoOps.CONNECT);                           // remove OP_CONNECT
            unsafe().finishConnect();
        }

        // 2. Then handle WRITE (writable; server uses in Phase 7)
        if (nioReadyOps.contains(NioIoOps.WRITE)) {
            forceFlush();                                                // force flush of queued data
        }

        // 3. Finally handle READ_AND_ACCEPT (readable / acceptable)
        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // * server: NioMessageUnsafe.read → step 9
        }                                                               //   child:  NioByteUnsafe.read (Phase 7)
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**Trigger**: `DefaultNioRegistration.handle` calls `handle.handle(...)`.
**Return**: none.
**Side effects**: none; dispatches based on readyOps.
**Semantics**: **This is the core dispatch from selector events to channel actions.** Three branches:
- `CONNECT`: client connect complete (OP_CONNECT set in Phase 4), calls `finishConnect`
- `WRITE`: socket writable (triggered by Phase 7's `setOpWrite`), calls `forceFlush` to write `ChannelOutboundBuffer`'s data
- `READ_AND_ACCEPT`: readable or acceptable, calls `read()` — for server channel it's `NioMessageUnsafe.read` (accept), for child channel it's `NioByteUnsafe.read` (read bytes)
Order matters: CONNECT first (ensure connection established), then WRITE (may free buffer), then READ (may produce new data to write). `NioIoOps.READ_AND_ACCEPT` is a composite mask of `READ | ACCEPT`, so the same code handles server's OP_ACCEPT and child's OP_READ. `CancelledKeyException` is caught: if the key is cancelled during processing (e.g., another thread closed the channel), close the channel.

#### 9. `alt readyOps & ACCEPT: NAU -> NAU: NioMessageUnsafe.read()`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioMessageChannel.java — NioMessageUnsafe
private final class NioMessageUnsafe extends AbstractNioUnsafe {

    private final List<Object> readBuf = new ArrayList<Object>();

    @Override
    public void read() {
        assert eventLoop().inEventLoop();
        final ChannelConfig config = config();
        final ChannelPipeline pipeline = pipeline();
        final RecvByteBufAllocator.Handle allocHandle = unsafe().recvBufAllocHandle();
        allocHandle.reset(config);

        boolean closed = false;
        Throwable exception = null;
        try {
            try {
                do {
                    int localRead = doReadMessages(readBuf);            // * → step 10
                    if (localRead == 0) {
                        break;                                            // no connections to accept, exit loop
                    }
                    if (localRead < 0) {
                        closed = true;                                    // EOF, close
                        break;
                    }

                    allocHandle.incMessagesRead(localRead);
                } while (continueReading(allocHandle));                  // allocHandle decides whether to continue
            } catch (Throwable t) {
                exception = t;
            }

            int size = readBuf.size();
            for (int i = 0; i < size; i ++) {
                readPending = false;
                pipeline.fireChannelRead(readBuf.get(i));                // * → step 12
            }
            readBuf.clear();
            allocHandle.readComplete();
            pipeline.fireChannelReadComplete();                          // notify read complete

            if (exception != null) {
                closed = closeOnReadError(exception);
                pipeline.fireExceptionCaught(exception);
            }

            if (closed) {
                inputShutdown = true;
                if (isOpen()) close(voidPromise());
            }
        } finally {
            // If autoRead is off and no pending read, remove OP_ACCEPT
            if (!readPending && !config.isAutoRead()) {
                removeReadOp();
            }
        }
    }
}
```

**Trigger**: `AbstractNioUnsafe.handle` calls `read()`.
**Return**: none.
**Side effects**:
- `readBuf` accumulates accepted `NioSocketChannel`s
- Each child is fired to pipeline via `fireChannelRead`
- `fireChannelReadComplete` at the end
**Semantics**: **This is the server channel's "read" — actually accept.** Loops `doReadMessages` to accept new connections until:
- Returns 0 (no new connections)
- Returns negative (EOF, channel closed)
- `allocHandle.continueReading()` returns false (read quota exhausted)
`allocHandle` is `RecvByteBufAllocator`'s handle, controlling the read loop count (default `MessageMaxMessagesPerRead`, 16). `readBuf` temporarily holds accepted channels, batch-fired to pipeline after the loop (avoiding firing per accept, reducing pipeline scheduling overhead).

#### 10. `loop accept batch: NAU -> SSC: doReadMessages(readBuf) — javaChannel().accept()`

**Execution**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected int doReadMessages(List<Object> buf) throws Exception {
    SocketChannel ch = SocketUtils.accept(javaChannel());                // * JDK ServerSocket.accept()
    try {
        if (ch != null) {
            buf.add(new NioSocketChannel(this, ch));                     // * wrap as Netty NioSocketChannel
            return 1;
        }
    } catch (Throwable t) {
        logger.warn("Failed to create a new channel from an accepted socket.", t);
        try { ch.close(); } catch (Throwable t2) { ... }
    }
    return 0;
}
```

**Trigger**: `NioMessageUnsafe.read` calls `doReadMessages(readBuf)`.
**Return**: 1 (accept succeeded), 0 (no new connection), negative (EOF).
**Side effects**: **JDK `SocketChannel` accepted**, wrapped as `NioSocketChannel` added to `readBuf`.
**Semantics**: `SocketUtils.accept` is a utility calling `JDK ServerSocketChannel.accept()`. In non-blocking mode, JDK accept returns null immediately if no new connection (doesn't block). When non-null, creates `NioSocketChannel(this, ch)` — `this` is the server channel (as parent), `ch` is the JDK `SocketChannel`. `NioSocketChannel`'s constructor is similar to `NioServerSocketChannel`'s: stores the JDK channel in `AbstractNioChannel.ch`, sets `readInterestOp = OP_READ`, calls `configureBlocking(false)`.

#### 11. `SSC --> NAU: SocketChannel -> new NioSocketChannel(this, ch)`

**Note**: see step 10. After `NioSocketChannel` is created, its `eventLoop` field is null (not yet registered to a worker), `registration` field is null, `readInterestOp = OP_READ`.

#### 12. `NAU -> PL: fireChannelRead(child) x N`

**Execution**:
```java
// NioMessageUnsafe.read
int size = readBuf.size();
for (int i = 0; i < size; i ++) {
    readPending = false;
    pipeline.fireChannelRead(readBuf.get(i));                            // * propagates inbound down the pipeline
}
```

**Trigger**: `NioMessageUnsafe.read` after the accept loop.
**Return**: none.
**Side effects**: `channelRead` event propagates inbound down the pipeline; each `ChannelInboundHandler.channelRead` is called with the `NioSocketChannel` instance as the message.
**Semantics**: Each accepted `NioSocketChannel` is passed to the pipeline as a `channelRead` event's message. Note: the "message" here is not bytes but a channel object — server pipeline handlers process channels, not data. The `ServerBootstrapAcceptor` at the pipeline tail receives it (next step).

#### 13. `PL -> SBA: ServerBootstrapAcceptor.channelRead(ctx, child)`

**Execution**:
```java
// io/netty/bootstrap/ServerBootstrap.java — ServerBootstrapAcceptor
@Override
@SuppressWarnings("unchecked")
public void channelRead(ChannelHandlerContext ctx, Object msg) {
    final Channel child = (Channel) msg;

    child.pipeline().addLast(childHandler);                              // * install business handler (ChannelInitializer)

    try {
        setChannelOptions(child, childOptions, logger);                 // apply childOption
    } catch (Throwable cause) {
        forceClose(child, cause);
        return;
    }
    setAttributes(child, childAttrs);                                     // apply childAttr

    if (!extensions.isEmpty()) {
        for (ChannelInitializerExtension extension : extensions) {
            try {
                extension.postInitializeServerChildChannel(child);
            } catch (Exception e) { ... }
        }
    }

    try {
        childGroup.register(child).addListener(future -> {              // * → step 15
            if (!future.isSuccess()) {
                forceClose(child, future.cause());
            }
        });
    } catch (Throwable t) {
        forceClose(child, t);
    }
}

private static void forceClose(Channel child, Throwable t) {
    child.unsafe().closeForcibly();
    logger.warn("Failed to register an accepted channel: {}", child, t);
}
```

**Trigger**: pipeline propagates `channelRead` inbound to `ServerBootstrapAcceptor`.
**Return**: none.
**Side effects**:
- child pipeline installs `childHandler` (user's `ChannelInitializer`)
- applies `childOption`, `childAttr`
- registers child to `childGroup` (worker)
**Semantics**: **This is the key handoff from server to worker for accepted channels.** `ServerBootstrapAcceptor` is the tail handler of the server pipeline, receiving child channels fired by server channel's `channelRead`. It does three things:
1. Install child handler (user's `ChannelInitializer`, runs after child registers)
2. Apply child option/attr (snapshotted from `ServerBootstrap` config)
3. Register to `childGroup` (worker)
On register failure, `forceClose` (force close, since the accept already happened — not closing leaks FDs).

#### 14. `SBA -> SC: child.pipeline().addLast(childHandler)`

**Note**: see step 13. `childHandler` is the user's `ChannelInitializer` configured via `ServerBootstrap.childHandler(...)`. After installation, it fires `initChannel` when the child registers to a worker EL.

#### 15. `SBA -> CG: childGroup.register(child)`

**Execution**:
```java
// ServerBootstrapAcceptor.channelRead
childGroup.register(child).addListener(future -> {
    if (!future.isSuccess()) {
        forceClose(child, future.cause());
    }
});
```

**Trigger**: `ServerBootstrapAcceptor.channelRead`.
**Return**: `ChannelFuture`, set to success on register completion.
**Side effects**: hands the child channel to the worker group.
**Semantics**: `childGroup.register(child)` is the same method as Phase 4 step 9's `boss.register(channel)` — `SingleThreadEventLoop.register(Channel)` → `unsafe.register(this, promise)` → `register0` → `doRegister` → `NioIoHandler.register` → `DefaultNioRegistration`. **The entire Phase 4 chain replays on the worker:**
- child binds to a worker EL
- JDK `SelectionKey` created (`interestOps=0`)
- `invokeHandlerAddedIfNeeded` triggers child's `ChannelInitializer.initChannel`, installing business handlers
- `fireChannelRegistered`
- `isActive()` is true (child is connected) → `fireChannelActive` → `doBeginRead` → submits `OP_READ` to worker selector

#### 16. `CG -> CEL: chooser.next().register(child)`

**Note**: `childGroup.next()` picks a worker EL round-robin. The subsequent chain is described in step 15's semantics.

#### 17. note: child channel walks the same register chain

**Note**: the child channel walks the complete Phase 4 chain, with differences:
- EventLoop is worker (not boss)
- channel is `NioSocketChannel` (not `NioServerSocketChannel`)
- `readInterestOp = OP_READ` (not `OP_ACCEPT`)
After registration, the worker selector watches `OP_READ`; business read/write enters Phase 7.

#### 18. `NAU -> PL: fireChannelReadComplete()`

**Execution**:
```java
// NioMessageUnsafe.read end
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // * fire channelReadComplete
```

**Trigger**: end of `NioMessageUnsafe.read`.
**Return**: none.
**Side effects**: `channelReadComplete` event propagates down the pipeline; each handler's `channelReadComplete` is called.
**Semantics**: `channelReadComplete` indicates "this batch of read is done". User handlers can do batch processing here (e.g., flush accumulated responses). `allocHandle.readComplete()` resets allocHandle state (read counters, etc.).

### Phase end state

| Field / resource | State |
|---|---|
| server `SelectionKey.interestOps` | `OP_ACCEPT` (continuously watching) |
| accepted child channels | registered to workers; worker selectors watching `OP_READ` |
| `ServerBootstrapAcceptor` | in server pipeline (queued in Phase 4 step 12 via `execute`) |
| worker EL threads | started, running `SingleThreadIoEventLoop.run()` main loop |

---

## Phase 7: business read/write on child channel

### Phase overview

- **Start**: client sends data; worker selector hits `OP_READ`.
- **End**: bytes delivered to business handlers via `fireChannelRead`; business handler writes response via `writeAndFlush`.
- **Key actions**:
  1. `NioByteUnsafe.read` loops reading bytes into `ByteBuf`.
  2. Each `ByteBuf` is passed to pipeline via `fireChannelRead`.
  3. Business handler processes and calls `ctx.writeAndFlush(msg)`.
  4. `doWrite` writes messages to JDK `SocketChannel`; sets `OP_WRITE` if buffer is full.
  5. Next select hits `OP_WRITE` → `forceFlush` retries.

### Trace

#### 1. note: selector hits OP_READ on worker thread

**Note**: the worker EL runs the same main loop as Phase 6, but the channel is a child and readyOps is `OP_READ`.

#### 2. `CEL -> NH: ioHandler.run -> processSelectedKey`

**Note**: same as Phase 6 steps 4-7, but the EventLoop is worker and the channel is a child. Eventually calls `AbstractNioUnsafe.handle`.

#### 3. `NH -> NAU: AbstractNioUnsafe.handle — NioByteUnsafe.read`

**Execution**: in `AbstractNioUnsafe.handle`, `readyOps` contains `OP_READ` (part of `READ_AND_ACCEPT`), taking the `read()` branch. For the child channel, `read()` is `NioByteUnsafe.read`:

```java
// io/netty/channel/nio/AbstractNioByteChannel.java — NioByteUnsafe
@Override
public final void read() {
    final ChannelConfig config = config();
    if (shouldBreakReadReady(config)) {                                 // check if read should be broken (e.g., channel closing)
        clearReadPending();
        return;
    }
    final ChannelPipeline pipeline = pipeline();
    final ByteBufAllocator allocator = config.getAllocator();
    final RecvByteBufAllocator.Handle allocHandle = unsafe().recvBufAllocHandle();
    allocHandle.reset(config);

    ByteBuf byteBuf = null;
    boolean close = false;
    try {
        do {
            byteBuf = allocHandle.allocate(allocator);                  // allocate ByteBuf
            allocHandle.lastBytesRead(doReadBytes(byteBuf));             // * → step 4, JDK SocketChannel.read
            if (allocHandle.lastBytesRead() <= 0) {
                // no data — release buffer
                byteBuf.release();
                byteBuf = null;
                close = allocHandle.lastBytesRead() < 0;                 // EOF
                if (close) {
                    readPending = false;
                }
                break;
            }

            allocHandle.incMessagesRead(1);
            readPending = false;
            pipeline.fireChannelRead(byteBuf);                          // * → step 5
            byteBuf = null;                                              // prevent double release in finally
        } while (allocHandle.continueReading());

        allocHandle.readComplete();
        pipeline.fireChannelReadComplete();                             // → step 7

        if (close) {
            closeOnRead(pipeline);                                       // EOF, close channel
        }
    } catch (Throwable t) {
        handleReadException(pipeline, byteBuf, t, close, allocHandle);
    } finally {
        if (!readPending && !config.isAutoRead()) {
            removeReadOp();                                              // remove OP_READ if autoRead off
        }
    }
}
```

**Trigger**: `AbstractNioUnsafe.handle` calls `read()`.
**Return**: none.
**Side effects**:
- Loops reading bytes into `ByteBuf`
- Each `ByteBuf` is passed to pipeline via `fireChannelRead`
- `fireChannelReadComplete` at the end
- EOF closes the channel
**Semantics**: differs from `NioMessageUnsafe.read` (Phase 6 step 9):
- `NioMessageUnsafe.read` reads "messages" (for server, channels) via `doReadMessages`
- `NioByteUnsafe.read` reads "bytes" via `doReadBytes`, filling a `ByteBuf`
Loops until `allocHandle.continueReading()` returns false (quota exhausted or buffer full). `allocHandle` is `AdaptiveRecvByteBufAllocator`'s handle, dynamically adjusting buffer size based on last read (avoiding waste or frequent resizing). `byteBuf = null` after fire is important — prevents double release in finally (the buffer is now owned by user handler).

#### 4. `loop read batch: NAU -> SC: doReadBytes(byteBuf) — javaChannel().read(byteBuf)`

**Execution**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected int doReadBytes(ByteBuf byteBuf) throws Exception {
    final RecvByteBufAllocator.Handle allocHandle = unsafe().recvBufAllocHandle();
    allocHandle.attemptedBytesRead(byteBuf.writableBytes());
    return byteBuf.writeBytes(javaChannel(), allocHandle.attemptedBytesRead());   // * JDK SocketChannel.read(buf)
}
```

**Trigger**: `NioByteUnsafe.read` calls `doReadBytes(byteBuf)`.
**Return**: bytes read (0 = no data, negative = EOF).
**Side effects**: bytes read into `byteBuf`.
**Semantics**: `byteBuf.writeBytes(javaChannel(), attemptedBytesRead)` is a `ByteBuf` method that internally calls `JDK SocketChannel.read(ByteBuffer)`. `attemptedBytesRead` is `byteBuf.writableBytes()` (buffer's remaining writable space). Return value is JDK `SocketChannel.read`'s return (bytes read, 0 = no data, -1 = EOF).

#### 5. `NAU -> PL: fireChannelRead(byteBuf)`

**Execution**:
```java
// NioByteUnsafe.read
pipeline.fireChannelRead(byteBuf);                                      // * propagates inbound down the pipeline
```

**Trigger**: `NioByteUnsafe.read` after each successful read.
**Return**: none.
**Side effects**: `channelRead` event propagates inbound down the pipeline; business handler's `channelRead` is called.
**Semantics**: **This is the entry point for business handlers receiving data.** User processes bytes in `channelRead(byteBuf)` (e.g., decode, business logic, generate response). The `ByteBuf` ownership transfers to the user handler — the user must release it (`ReferenceCountUtil.release`) or pass it downstream (via `ctx.fireChannelRead`). Failing to release causes a memory leak; Netty's `ResourceLeakDetector` detects this.

#### 6. `PL -> U: business handler.channelRead(msg)`

**Note**: business handler processes bytes in `channelRead`. Typical patterns:
- `ByteToMessageDecoder` decodes bytes to POJO
- `SimpleChannelInboundHandler` handles POJO
- After processing, calls `ctx.writeAndFlush(response)` to send response

#### 7. `NAU -> PL: fireChannelReadComplete()`

**Execution**:
```java
// NioByteUnsafe.read end
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // * fire channelReadComplete
```

**Trigger**: end of `NioByteUnsafe.read`.
**Return**: none.
**Side effects**: `channelReadComplete` event propagates down the pipeline.
**Semantics**: indicates "this batch of read is done". Users can do batch processing here, e.g., flush accumulated responses. Typical: `MessageToMessageDecoder` flushes in `channelReadComplete`.

#### 8. `U -> PL: ctx.writeAndFlush(msg)`

**Note**: business handler calls `ctx.writeAndFlush(msg)` to send a response. The message flows **outbound** through the pipeline, through encoders (e.g., `MessageToByteEncoder` encodes POJO to ByteBuf), eventually calling `unsafe.write` to add to `ChannelOutboundBuffer`, then `unsafe.flush` triggers the actual write.

#### 9. `PL -> SC: AbstractNioByteChannel.doWrite(outboundBuffer) — javaChannel().write(...)`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioByteChannel.java
@Override
protected void doWrite(ChannelOutboundBuffer in) throws Exception {
    int writeSpinCount = config().getWriteSpinCount();                   // default 16, single-write retry count
    int msgCount = 0;
    do {
        Object msg = in.current();                                       // peek queue head
        if (msg == null) {
            // queue empty, all written
            break;
        }
        msgCount += writeSpinCount < 0 ?
                Integer.MAX_VALUE : doWriteInternal(in, msg);            // * → step 9b
    } while (msgCount > 0);
    in.progress(msgCount);

    if (msgCount > 0) {
        // not done — set OP_WRITE
        incompleteWrite(msgCount < 0);                                   // * → step 10
    }
}

// step 9b
private int doWriteInternal(ChannelOutboundBuffer in, Object msg) throws Exception {
    if (msg instanceof ByteBuf) {
        ByteBuf buf = (ByteBuf) msg;
        if (!buf.isReadable()) {
            in.remove();                                                 // empty buffer, remove
            return 0;
        }

        final int localFlushedAmount = doWriteBytes(buf);                // * JDK SocketChannel.write
        if (localFlushedAmount > 0) {
            in.progress(localFlushedAmount);                             // update progress
            if (!buf.isReadable()) {
                in.remove();                                             // fully written, remove
            }
            return 1;
        }
    } else if (msg instanceof FileRegion) {
        // FileRegion handling (zero-copy)
        ...
    }
    // unsupported message type
    throw new UnsupportedOperationException(...);
}

protected final void incompleteWrite(boolean setOpWrite) {
    if (setOpWrite) {
        setOpWrite();                                                    // → step 10
    } else {
        clearOpWrite();
        eventLoop().execute(flushTask);                                  // retry later
    }
}

protected final void setOpWrite() {
    final IoRegistration registration = registration();
    if (!registration.isValid()) return;
    addAndSubmit(NioIoOps.WRITE);                                        // * submit OP_WRITE
}
```

**Trigger**: `unsafe.flush0` calls `doWrite(outboundBuffer)`.
**Return**: none.
**Side effects**:
- Loops writing `ChannelOutboundBuffer`'s messages to JDK channel
- Removes from buffer when fully written
- Sets `OP_WRITE` if not fully written, waiting for next selector notification
**Semantics**: `writeSpinCount` limits single-write loop iterations, preventing one channel from starving others. `doWriteBytes` calls `JDK SocketChannel.write(ByteBuffer)`. If it returns 0 (socket buffer full), `doWriteInternal` returns 0 → `msgCount` doesn't increase → loop exits → `incompleteWrite(true)` → `setOpWrite()` submits `OP_WRITE`.

#### 10. `alt write buffer full: SC -> NH: addAndSubmit(WRITE) — key.interestOps |= OP_WRITE`

**Execution**: see step 9's `setOpWrite` → `addAndSubmit(NioIoOps.WRITE)`, same mechanism as Phase 5 step 9 (`registration.submit` → `key.interestOps`). The difference is that this submits `OP_WRITE` (8), not `OP_ACCEPT`.

#### 11. note: next select hits WRITE -> forceFlush

**Note**: next time the worker selector hits `OP_WRITE`, control returns to `AbstractNioUnsafe.handle` (Phase 6 step 8), where `nioReadyOps.contains(NioIoOps.WRITE)` is true, calling `forceFlush()`:

```java
// AbstractNioChannel.java — AbstractNioUnsafe
@Override
public final void forceFlush() {
    // mark pending flush as half-flushed, retry flush immediately
    ...
    super.flush0();                                                      // → calls doWrite again
}
```

`forceFlush` calls `flush0` → `doWrite` to retry. After writing is complete, `clearOpWrite` removes `OP_WRITE`:

```java
// AbstractNioByteChannel.java
protected final void clearOpWrite() {
    final IoRegistration registration = registration();
    if (!registration.isValid()) return;
    removeAndSubmit(NioIoOps.WRITE);                                     // * remove OP_WRITE
}
```

### Phase end state

| Field / resource | State |
|---|---|
| child `SelectionKey.interestOps` | `OP_READ` (normal), or `OP_READ \| OP_WRITE` (when buffer full) |
| `ChannelOutboundBuffer` | empty after writing; contains unsent messages if write incomplete |
| business traffic | continuous read/write until channel is closed |

---

## Phase 8: close channel

### Phase overview

- **Start**: user or business handler calls `channel.close()` or `ctx.close()`.
- **End**: JDK channel closed, `SelectionKey` cancelled, pipeline fires `channelInactive` + `channelUnregistered`.
- **Key actions**:
  1. `AbstractUnsafe.close` sets `closeInitiated`, sets `outboundBuffer = null` to forbid further writes.
  2. `doClose0` calls `doClose` (`NioServerSocketChannel.doClose` or `NioSocketChannel.doClose`), closing the JDK channel.
  3. `fireChannelInactiveAndDeregister` → `deregister` → `doDeregister`.
  4. `doDeregister` calls `registration.cancel()` → `key.cancel()`.
  5. pipeline fires `channelInactive` + `channelUnregistered`.

### Trace

#### 1. `U -> SC: channel.close() (or ctx.close())`

**Note**: business handler or user calls `channel.close()` / `ctx.close()`. `channel.close()` flows outbound through the pipeline, eventually calling `unsafe.close`.

#### 2. `SC -> AU: unsafe.close(promise)`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public void close(final ChannelPromise promise) {
    assertEventLoop();
    ClosedChannelException closedChannelException =
            StacklessClosedChannelException.newInstance(AbstractChannel.class, "close(ChannelPromise)");
    close(promise, closedChannelException, closedChannelException);     // * → step 3
}
```

**Trigger**: pipeline propagates `close` outbound to the head context, which calls `unsafe.close`.
**Return**: none; notified via promise.
**Side effects**: none; constructs `ClosedChannelException` as cause, calls the three-arg `close`.
**Semantics**: `StacklessClosedChannelException` is Netty's "stackless" exception — records only the class name without the stack, reducing overhead (close exceptions are common, filling stack each time is too expensive).

#### 3. `AU -> AU: closeInitiated = true; outboundBuffer = null`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
protected void close(final ChannelPromise promise, final Throwable cause,
                     final ClosedChannelException closeCause) {
    if (!promise.setUncancellable()) return;

    if (closeInitiated) {                                                // already closing
        if (closeFuture.isDone()) {
            safeSetSuccess(promise);                                     // already closed
        } else if (!(promise instanceof VoidChannelPromise)) {
            closeFuture.addListener(future -> promise.setSuccess());     // attach listener to wait for close completion
        }
        return;
    }

    closeInitiated = true;                                               // * mark closing started

    final boolean wasActive = isActive();
    final ChannelOutboundBuffer outboundBuffer = this.outboundBuffer;
    this.outboundBuffer = null;                                          // * forbid further writes/flushes
    Executor closeExecutor = prepareToClose();                           // NIO usually returns null
    if (closeExecutor != null) {
        // Some transports (e.g., NIO with SO_LINGER) need to close on a dedicated executor
        closeExecutor.execute(() -> {
            try { doClose0(promise); }
            finally { invokeLater(() -> {
                if (outboundBuffer != null) {
                    outboundBuffer.failFlushed(cause, false);           // fail all pending writes
                    outboundBuffer.close(closeCause);
                }
                fireChannelInactiveAndDeregister(wasActive);            // → step 6
            }); }
        });
    } else {
        // NIO default — close directly on EL thread
        try {
            doClose0(promise);                                           // * → step 4
        } finally {
            if (outboundBuffer != null) {
                outboundBuffer.failFlushed(cause, false);                // fail all pending writes
                outboundBuffer.close(closeCause);
            }
        }
        if (inFlush0) {
            invokeLater(() -> fireChannelInactiveAndDeregister(wasActive));
        } else {
            fireChannelInactiveAndDeregister(wasActive);                 // * → step 6
        }
    }
}
```

**Trigger**: `AbstractUnsafe.close(promise)` calls the three-arg `close`.
**Return**: none; notified via promise.
**Side effects**:
- `closeInitiated = true` (prevents duplicate close)
- `outboundBuffer = null` (subsequent writes fail directly)
- `wasActive` records pre-close state
**Semantics**: **Idempotent design** — `closeInitiated` prevents duplicate close; a second call attaches a listener to wait for the first close to complete. `outboundBuffer = null` is key — subsequent `write` checks `outboundBuffer == null` and fails directly, avoiding new messages during close. `prepareToClose()` returns null in NIO by default, but `NioSocketChannel` returns a dedicated executor when `SO_LINGER > 0` is configured — because `SO_LINGER` makes `close` blocking, can't block the EL thread, so it goes to a dedicated thread. `outboundBuffer.failFlushed` fails all pending writes (notifies user promises), `outboundBuffer.close` releases all buffers.

#### 4. `AU -> SC: doClose0 -> doClose() — javaChannel().close()`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void doClose0(ChannelPromise promise) {
    try {
        doClose();                                                       // * → step 5
        closeFuture.setClosed();                                         // * mark closeFuture complete
        safeSetSuccess(promise);
    } catch (Throwable t) {
        closeFuture.setClosed();
        safeSetFailure(promise, t);
    }
}
```

```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected void doClose() throws Exception {
    javaChannel().close();                                               // * JDK ServerSocketChannel.close()
}
```

**Trigger**: `AbstractUnsafe.close` calls `doClose0(promise)`.
**Return**: none; notified via promise.
**Side effects**: **JDK channel closed**, FD released.
**Semantics**: `NioServerSocketChannel.doClose` directly calls JDK `ServerSocketChannel.close()`. `NioSocketChannel.doClose` is more complex (handles half-close: `SO_LINGER`, `outputShutdown`, peer `FIN`, etc.), but the core action is still `javaChannel().close()`. `closeFuture.setClosed()` notifies all listeners waiting on `closeFuture` (e.g., user's `f.channel().closeFuture().sync()` returns).

#### 5. `AU -> AU: closeFuture.setClosed()`

**Note**: see step 4. `closeFuture.setClosed()` fires all listeners waiting for channel close (e.g., user's `f.channel().closeFuture().sync()` returns).

#### 6. `AU -> PL: fireChannelInactiveAndDeregister`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void fireChannelInactiveAndDeregister(final boolean wasActive) {
    deregister(voidPromise(), wasActive && !isActive());                // * → step 7
}
```

**Trigger**: `AbstractUnsafe.close`.
**Return**: none.
**Side effects**: none; calls `deregister`.
**Semantics**: `wasActive && !isActive()` means "if active before close and now inactive, fire channelInactive".

#### 7. `AU -> AN: doDeregister()`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void deregister(final ChannelPromise promise, final boolean fireChannelInactive) {
    if (!promise.setUncancellable()) return;
    if (!registered) { safeSetSuccess(promise); return; }

    // As a user may call deregister() from within any method while doing processing in the ChannelPipeline,
    // we need to ensure we do the actual deregister operation later.
    invokeLater(new Runnable() {
        @Override
        public void run() {
            try {
                doDeregister();                                          // * → step 8
            } catch (Throwable t) {
                logger.warn("Unexpected exception occurred while deregistering a channel.", t);
            } finally {
                if (fireChannelInactive) {
                    pipeline.fireChannelInactive();                      // * → step 9
                }
                if (registered) {
                    registered = false;
                    pipeline.fireChannelUnregistered();                 // * → step 9
                }
                safeSetSuccess(promise);
            }
        }
    });
}
```

```java
// io/netty/channel/nio/AbstractNioChannel.java
@Override
protected void doDeregister() throws Exception {
    IoRegistration registration = this.registration;
    if (registration != null) {
        this.registration = null;                                        // * clear field
        registration.cancel();                                           // * → step 8b
    }
}
```

**Trigger**: `fireChannelInactiveAndDeregister` → `deregister`.
**Return**: none.
**Side effects**: `AbstractNioChannel.registration = null`, calls `registration.cancel()`.
**Semantics**: `invokeLater` instead of direct call to avoid nested pipeline modification if user calls `pipeline.xxx` during deregister. `doDeregister` takes the registration, clears the field (preventing duplicate cancel), and calls `cancel`.

#### 8. `AN -> NH: registration.cancel() — key.cancel()`

**Execution** (step 8b):
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public boolean cancel() {
    if (!canceled.compareAndSet(false, true)) return false;             // idempotent
    key.cancel();                                                        // * JDK key.cancel()
    cancelledKeys++;
    if (cancelledKeys >= CLEANUP_INTERVAL) {                             // accumulated cancels exceed threshold
        cancelledKeys = 0;
        needsToSelectAgain = true;                                       // mark for re-select
    }
    handle.unregistered();                                               // callback AbstractNioUnsafe.unregistered
    return true;
}
```

**Trigger**: `doDeregister` calls `registration.cancel()`.
**Return**: true (cancelled), false (already cancelled).
**Side effects**: **JDK `SelectionKey` cancelled**; selector cleans it on next select.
**Semantics**: `canceled` uses `AtomicBoolean` for idempotency (multiple cancels only take effect once). `key.cancel()` marks the key invalid; the selector removes it from keys on next select. `cancelledKeys++` accumulates; when exceeding `CLEANUP_INTERVAL` (256), sets `needsToSelectAgain = true` — detected by Phase 6 step 6's `processSelectedKeysOptimized`, triggering a re-select to clean the selector's internal cache (avoiding holding many cancelled keys). `handle.unregistered()` callbacks `AbstractNioUnsafe`, allowing cleanup (e.g., closing the JDK channel).

#### 9. `AU -> PL: fireChannelUnregistered()`

**Execution**: see step 7's `deregister` listener:
```java
if (fireChannelInactive) {
    pipeline.fireChannelInactive();
}
if (registered) {
    registered = false;
    pipeline.fireChannelUnregistered();
}
```

**Trigger**: inside `deregister`'s `invokeLater`.
**Return**: none.
**Side effects**: `channelInactive` and `channelUnregistered` events propagate down the pipeline.
**Semantics**: channel fully torn down. User handlers can do cleanup in `channelInactive` (e.g., close DB connections, save state).

### Phase end state

| Field / resource | State |
|---|---|
| JDK `ServerSocketChannel` / `SocketChannel` | closed, FD released |
| JDK `SelectionKey` | cancelled, cleaned on next select |
| `AbstractNioChannel.registration` | null |
| `registered` | false |
| `closeInitiated` | true |
| `closeFuture` | complete |
| pipeline | fired `channelInactive` + `channelUnregistered` |

---

## Phase 9: shutdown EventLoopGroup

### Phase overview

- **Start**: user calls `group.shutdownGracefully()`.
- **End**: all EL threads exit, all JDK `Selectors` closed, group's `terminationFuture` completes.
- **Key actions**:
  1. `shutdown0` flips state to `ST_SHUTTING_DOWN`, wakes up the selector.
  2. EL thread wakes from select; `confirmShutdown` checks exit conditions.
  3. After the quiet period with no task activity, `confirmShutdown` returns true; the main loop exits.
  4. `cleanup` calls `ioHandler.destroy()` → `selector.close()`.
  5. group's `terminationListener` waits for all children to terminate, completing `terminationFuture`.

### Trace

#### 1. `U -> BG: shutdownGracefully()`

**Execution**:
```java
// io/netty/util/concurrent/SingleThreadEventExecutor.java
@Override
public Future<?> shutdownGracefully(long quietPeriod, long timeout, TimeUnit unit) {
    ...
    shutdown0(unit.toNanos(quietPeriod), unit.toNanos(timeout), ST_SHUTTING_DOWN);   // * → step 2
    return terminationFuture();
}
```

**Trigger**: user code `boss.shutdownGracefully()` / `worker.shutdownGracefully()`.
**Return**: `terminationFuture`, completed when all ELs terminate.
**Side effects**: none; calls `shutdown0`.
**Semantics**: `quietPeriod` is the silent period (default 2s) — if any task activity occurs during this period, the timer resets. `timeout` is the hard timeout (default 15s) — forces exit when reached. Returns `terminationFuture` which the user can `await`.

#### 2. `BG -> EL: shutdown0(ST_SHUTTING_DOWN) — wakeup(selector)`

**Execution**:
```java
// io/netty/util/concurrent/SingleThreadEventExecutor.java
private void shutdown0(long quietPeriod, long timeout, int shutdownState) {
    if (isShuttingDown()) return;

    boolean inEventLoop = inEventLoop();
    boolean wakeup;
    int oldState;
    for (;;) {
        if (isShuttingDown()) return;
        int newState;
        wakeup = true;
        oldState = state;
        if (inEventLoop) {
            newState = shutdownState;
        } else {
            switch (oldState) {
                case ST_NOT_STARTED:
                case ST_STARTED:
                case ST_SUSPENDING:
                case ST_SUSPENDED:
                    newState = shutdownState;
                    break;
                default:
                    newState = oldState;
                    wakeup = false;
            }
        }
        if (STATE_UPDATER.compareAndSet(this, oldState, newState)) break;
    }
    if (quietPeriod != -1) gracefulShutdownQuietPeriod = quietPeriod;
    if (timeout != -1) gracefulShutdownTimeout = timeout;

    if (ensureThreadStarted(oldState)) return;                          // if not previously started, start thread

    if (wakeup) {
        taskQueue.offer(WAKEUP_TASK);
        if (!addTaskWakesUp) {
            wakeup(inEventLoop);                                         // * NioIoHandler.wakeup -> selector.wakeup()
        }
    }
}
```

**Trigger**: inside `shutdownGracefully`.
**Return**: none.
**Side effects**:
- `state` flipped to `ST_SHUTTING_DOWN` (via CAS, spinning until success)
- `gracefulShutdownQuietPeriod` / `gracefulShutdownTimeout` set
- `wakeup(inEventLoop)` calls `NioIoHandler.wakeup` → `selector.wakeup()`, waking the EL thread from select
**Semantics**: `state` is modified via CAS because multiple threads may call shutdown concurrently. `wakeup = true` means the selector needs to be woken — the EL thread may be blocked in `selector.select(timeout)` and must be woken to detect the state change. `WAKEUP_TASK` is an empty task; offering it to taskQueue also wakes (since select checks taskQueue before blocking). `ensureThreadStarted` handles edge case: if state was `ST_NOT_STARTED`, start the thread first; after starting, the thread checks state, finds `ST_SHUTTING_DOWN`, and goes directly into the shutdown flow.

#### 3. `EL -> EL: confirmShutdown() == true`

**Execution**:
```java
// io/netty/util/concurrent/SingleThreadEventExecutor.java
protected boolean confirmShutdown() {
    if (!isShuttingDown()) return false;
    if (!inEventLoop()) throw new IllegalStateException("must be invoked from an event loop");

    cancelScheduledTasks();                                              // cancel all scheduled tasks

    if (gracefulShutdownStartTime == 0) {
        gracefulShutdownStartTime = getCurrentTimeNanos();               // record shutdown start time
    }

    if (runAllTasks() || runShutdownHooks()) {                          // run remaining tasks and shutdown hooks
        if (isShutdown()) return true;                                   // hard shutdown, exit
        if (gracefulShutdownQuietPeriod == 0) return true;              // quietPeriod=0, exit
        taskQueue.offer(WAKEUP_TASK);
        return false;                                                    // task activity — reset quiet period
    }

    final long nanoTime = getCurrentTimeNanos();

    if (isShutdown() || nanoTime - gracefulShutdownStartTime > gracefulShutdownTimeout) {
        return true;                                                     // * timeout — force exit
    }

    if (nanoTime - lastExecutionTime <= gracefulShutdownQuietPeriod) {
        // task activity within quiet period — keep waiting
        taskQueue.offer(WAKEUP_TASK);
        try { Thread.sleep(100); } catch (InterruptedException e) { }
        return false;
    }

    // no task activity during quiet period — safe to exit
    return true;                                                         // *
}
```

**Trigger**: main loop's `do { ... } while (!confirmShutdown() && !canSuspend())`.
**Return**: true means the main loop can exit.
**Side effects**:
- Cancels all scheduled tasks
- Runs remaining tasks and shutdown hooks
- Checks quiet period and timeout
**Semantics**: `confirmShutdown` is the core of graceful shutdown:
1. **Cancel scheduled tasks** — no new scheduled tasks will execute.
2. **Run remaining tasks** — drain the taskQueue to ensure no tasks are lost.
3. **Check quiet period** — if there's task activity within `gracefulShutdownQuietPeriod` (`lastExecutionTime` updated), reset the wait.
4. **Check hard timeout** — force exit when `gracefulShutdownTimeout` is reached.
Returns true; main loop exits; enters `cleanup`.

#### 4. `EL -> NH: cleanup() -> ioHandler.destroy()`

**Execution**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
protected final void cleanup() {
    assert inEventLoop();
    ioHandler.destroy();                                                 // * NioIoHandler.destroy
}
```

**Trigger**: after main loop exits, `SingleThreadEventExecutor`'s thread entry calls `cleanup` in finally.
**Return**: none.
**Side effects**: none; calls `ioHandler.destroy`.
**Semantics**: `cleanup` is the cleanup hook `SingleThreadEventExecutor` leaves for subclasses, called before the EL thread exits. `SingleThreadIoEventLoop` overrides it, forwarding to `ioHandler.destroy`.

#### 5. `NH -> JDK: selector.close()`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public void destroy() {
    try {
        selector.close();                                                // * JDK Selector.close()
    } catch (IOException e) {
        logger.warn("Failed to close a selector.", e);
    }
}
```

**Trigger**: `cleanup` calls `ioHandler.destroy`.
**Return**: none.
**Side effects**: **JDK `Selector` closed**, releasing all selector internal resources.
**Semantics**: closing the selector is the final step, ensuring all SelectionKeys are invalidated and FDs released. If there were unwatched channels when the selector is closed, their keys are automatically cancelled (cleaned on next select).

#### 6. `EL --> BG: terminationFuture.setSuccess`

**Execution**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java
// (terminationListener attached at construction)
final FutureListener<Object> terminationListener = future -> {
    if (terminatedChildren.incrementAndGet() == children.length) {
        terminationFuture.setSuccess(null);                              // * all children terminated — complete group's terminationFuture
    }
};
```

**Trigger**: each child EL's `terminationFuture` completes (set by `SingleThreadEventExecutor` after thread exit).
**Return**: none.
**Side effects**: `terminatedChildren` increments; when all children terminate, sets `terminationFuture` to success.
**Semantics**: the group waits for all children to terminate before completing its own `terminationFuture`. This is the group-level "wait for all ELs to exit".

#### 7. `BG --> U: terminationFuture done`

**Note**: the `terminationFuture` returned by `shutdownGracefully()` completes; user code continues. After both `boss` and `worker` are shut down, the ServerBootstrap lifecycle is fully finished.

### Phase end state

| Field / resource | State |
|---|---|
| all EL threads | exited |
| all JDK `Selectors` | closed |
| `state` | `ST_TERMINATED` |
| `terminationFuture` | complete |
| ServerBootstrap | lifecycle fully finished |

---

## Appendix: Key design points summary

1. **EventLoop binding is permanent** — once a channel is bound to an EL, all subsequent operations run on that EL thread, no synchronization needed (Phase 4 step 1).
2. **IoHandle abstraction decouples** — 4.2 introduces `IoHandle`/`IoRegistration`/`IoHandler` three layers, so the channel doesn't directly touch the JDK selector, supporting NIO/Epoll/IoUring (Phase 4 steps 4-9).
3. **Two-step registration** — `interestOps=0` registration, then submit read ops on `channelActive`, avoiding events when pipeline isn't ready (Phase 4 step 7 + Phase 5 steps 8-10).
4. **selectedKeys array optimization** — reflectively replaces JDK SelectorImpl's `selectedKeys` field, avoiding iterator allocation (Phase 0-1 step 6).
5. **Lazy EL thread start** — thread starts only on `execute`, saving resources (Phase 4 step 1).
6. **Attachment decoupling** — `processSelectedKey` gets `DefaultNioRegistration` via `k.attachment()`, not holding the channel directly, decoupling IO strategy (Phase 6 step 7).
7. **wakeup optimization** — `wakenUp` AtomicBoolean reduces `selector.wakeup()` calls (an expensive syscall) (Phase 6 step 4).
8. **Graceful shutdown** — `confirmShutdown` quiet period + hard timeout, ensuring no tasks are lost (Phase 9 step 3).
