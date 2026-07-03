# Netty Client Lifecycle — Phase-by-Phase Trace

> **Version**: Netty 4.2.15.Final
> **Source**: locally extracted `netty-transport-4.2.15.Final-sources.jar` and `netty-common-4.2.15.Final-sources.jar`
> **Companion diagram**: [`BootStrap.Flow.puml`](./BootStrap.Flow.puml) — this document follows its 9 phases in order
> **Chinese version**: [`BootStrap.Flow.zh.md`](./BootStrap.Flow.zh.md)
> **Server counterpart**: [`ServerBootStrap.Flow.md`](./ServerBootStrap.Flow.md)

---

## 0. Conventions

### 0.1 Bootstrap code

The trace follows this client bootstrap code:

```java
EventLoopGroup group = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
Bootstrap b = new Bootstrap()
    .group(group)
    .channel(NioSocketChannel.class)
    .handler(new ChannelInitializer<SocketChannel>() {
        protected void initChannel(SocketChannel ch) {
            ch.pipeline().addLast(new MyClientHandler());
        }
    });
ChannelFuture f = b.connect("127.0.0.1", 8080).sync();
f.channel().closeFuture().sync();
group.shutdownGracefully();
```

### 0.2 Per-message format

Each sequence message is described in five sections (omitted if empty):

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
| User thread | The main thread calling `bootstrap.connect(...)` |
| EL thread | Short for EventLoop thread |
| Register | The action of associating a JDK `SelectableChannel` with a JDK `Selector` |
| Activate | A channel enters `isActive() == true` state |
| Submit ops | Call `key.interestOps(...)` to change the events the selector listens to |
| Non-blocking connect | `SocketChannel.connect` in non-blocking mode returns immediately; the connection may not yet be established, requiring `finishConnect` to confirm later |

### 0.5 Key differences between client and server

| Dimension | Server (`ServerBootstrap`) | Client (`Bootstrap`) |
|---|---|---|
| EventLoopGroup | `boss` + `worker` (two groups) | single `group` |
| Channel type | `NioServerSocketChannel` | `NioSocketChannel` |
| `readInterestOp` | `OP_ACCEPT` | `OP_READ` (hardcoded by `AbstractNioByteChannel`) |
| Entry operation | `bind(port)` | `connect(host, port)` |
| User handler config | `childHandler` (for child channels) | `handler` (for this channel) |
| Activation condition | bind succeeds | connect succeeds (`isActive()` = `isOpen() && isConnected()`) |
| Main IO action | accept new connections | direct read/write of data |
| Phase 5 complexity | simple (bind succeeds immediately → channelActive) | complex (non-blocking connect may need OP_CONNECT + finishConnect, two steps) |

---

## Phase 0-1: Bootstrap & EventLoopGroup construction

### Phase overview

- **Start**: user code enters `new Bootstrap()` and `new MultiThreadIoEventLoopGroup(...)`.
- **End**: `group` (single `MultiThreadIoEventLoopGroup`) is constructed with `CPU*2` `SingleThreadIoEventLoop` instances; each loop holds its own `NioIoHandler` and JDK `Selector`.
- **Key actions**: open JDK `Selector`; reflectively replace its internal `selectedKeys` field with Netty's `SelectedSelectionKeySet`.
- **Not started**: EventLoop worker threads are not started yet; they lazy-start on the first `eventLoop.execute(...)` in Phase 4.
- **Difference from server**: server constructs two groups (boss + worker); client constructs only one — it handles both connect and subsequent read/write.

### Trace

#### 1. `U -> B: new Bootstrap()`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
public Bootstrap() { }
```

**Trigger**: user code `new Bootstrap()`.
**Return**: empty `Bootstrap` instance.
**Side effects**: all fields (`group`, `resolver`, `remoteAddress`, `handler`) hold defaults (null).
**Semantics**: `Bootstrap` is a client configuration collector; it does not hold network resources itself. The empty constructor is enough; subsequent `.group()`, `.channel()`, `.handler()` chain calls fill fields. Compared to server `ServerBootstrap`, the client doesn't need `childGroup`/`childHandler` (no "accepted child channel" concept).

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
**Semantics**: identical to server — `NioIoHandler.newFactory()` returns an `IoHandlerFactory`; each EventLoop later calls `newHandler(executor)` to obtain its own `NioIoHandler`. The client creates only one group; all subsequent IO (connect, read, write) happens on this group.

#### 3. `loop: BG -> EL: new SingleThreadIoEventLoop(this, executor, ioHandlerFactory)` × nThreads

**Execution**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java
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
                ...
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
    ...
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
- `chooser` set to `DefaultEventExecutorChooserFactory.newChooser(children)`
- Each child gets a `terminationListener`
**Semantics**: `nThreads` defaults to `CPU * 2`. `ThreadPerTaskExecutor` uses `DefaultThreadFactory` to create threads, **but the threads are not started yet** — the real thread start happens in Phase 4's `eventLoop.execute(...)`.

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
**Semantics**: each EventLoop owns its own `NioIoHandler`, i.e. its own JDK `Selector`. This lets each EL thread only select on its own selector, avoiding cross-thread synchronization.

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
**Semantics**: identical to server.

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
**Semantics**: JDK `Selector.selectedKeys()` defaults to `HashSet`, which allocates an iterator per iteration, producing garbage in IO-intensive scenarios. Netty replaces it with an array-based set: `SelectionKey` is `add`ed to the end, traversed by index, then `reset()` clears the size — zero iterator allocation.

### Phase end state

| Field / resource | State |
|---|---|
| `group` | holds `CPU*2` `SingleThreadIoEventLoop` |
| each `SingleThreadIoEventLoop.ioHandler` | one `NioIoHandler` instance |
| each `NioIoHandler.unwrappedSelector` | one open JDK `Selector` |
| each `NioIoHandler.selectedKeys` | one `SelectedSelectionKeySet` array, replaced into JDK Selector internals |
| EventLoop worker threads | **not started**; lazy-start on Phase 4's `eventLoop.execute(...)` |
| `chooser` | round-robin |

---

## Phase 2-3: configure & create channel

### Phase overview

- **Start**: user code `.group(group)`.
- **End**: `NioSocketChannel` is created and initialized (with user's `handler` installed); handed to group for registration.
- **Key actions**:
  1. Configure Bootstrap fields: group, channelFactory, handler, etc.
  2. `connect(host, port)` triggers `doResolveAndConnect` → `initAndRegister`.
  3. Reflectively create `NioSocketChannel`; open JDK `SocketChannel`; set non-blocking; `readInterestOp = OP_READ` (hardcoded by `AbstractNioByteChannel`).
  4. `Bootstrap.init` installs `config.handler()` (directly, no need for `ChannelInitializer` to defer like server).
- **Difference from server**: server `init` must use `ChannelInitializer` to defer `ServerBootstrapAcceptor` installation; client `init` directly installs `config.handler()` (no acceptor concept). However, users commonly use `ChannelInitializer` to install multiple handlers, which is identical to server.

### Trace

#### 1. `U -> B: .group(group).channel(NioSocketChannel.class).handler(...)`

**Execution** (chain calls):

```java
// io/netty/bootstrap/AbstractBootstrap.java
public B group(EventLoopGroup group) {
    ObjectUtil.checkNotNull(group, "group");
    if (this.group != null) {
        throw new IllegalStateException("group set already");
    }
    this.group = group;                                                   // * Bootstrap.group = group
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
        this.constructor = clazz.getConstructor();                        // * grab NioSocketChannel no-arg ctor
    } catch (NoSuchMethodException e) {
        throw new IllegalArgumentException("Class " + StringUtil.simpleClassName(clazz) +
                " does not have a public non-arg constructor", e);
    }
}

// io/netty/bootstrap/Bootstrap.java  (AbstractBootstrap.handler)
public B handler(ChannelHandler handler) {
    this.handler = ObjectUtil.checkNotNull(handler, "handler");
    return self();
}
```

**Trigger**: user chain calls.
**Return**: `this` (for chaining).
**Side effects**:
- `AbstractBootstrap.group = group`
- `AbstractBootstrap.channelFactory = ReflectiveChannelFactory(NioSocketChannel.class)`
- `AbstractBootstrap.handler = user's handler` (could be `ChannelInitializer` or a single handler)
**Semantics**: `channel(Class)` wraps the class in `ReflectiveChannelFactory` — `AbstractBootstrap` only holds the `ChannelFactory` interface, allowing users to replace it with a custom factory. `group` can be set only once; throws `IllegalStateException` to prevent misuse. **Difference from server**: server uses `childHandler` for child channel config; client uses `handler` for this channel's config (only one channel).

#### 2. `U -> B: connect(remoteAddress)` → `B -> AB: validate()`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
public ChannelFuture connect(String inetHost, int inetPort) {
    return connect(InetSocketAddress.createUnresolved(inetHost, inetPort));
}

public ChannelFuture connect(SocketAddress remoteAddress) {
    ObjectUtil.checkNotNull(remoteAddress, "remoteAddress");
    validate();
    return doResolveAndConnect(remoteAddress, config.localAddress());
}

@Override
public Bootstrap validate() {
    super.validate();
    if (config.handler() == null) {
        throw new IllegalStateException("handler not set");
    }
    return this;
}

// io/netty/bootstrap/AbstractBootstrap.java
public B validate() {
    if (group == null) {
        throw new IllegalStateException("group not set");
    }
    if (channelFactory == null) {
        throw new IllegalStateException("channel or channelFactory not set");
    }
    return self();
}
```

**Trigger**: user code `b.connect("127.0.0.1", 8080)`.
**Return**: `ChannelFuture`, set to success when connect completes.
**Side effects**: none; just validation.
**Semantics**: `validate()` is fail-fast, ensuring required fields are configured. The client validates `handler` (not `childHandler`); throws if not set.

#### 3. `B -> B: doResolveAndConnect(remoteAddress, localAddress)`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
private ChannelFuture doResolveAndConnect(final SocketAddress remoteAddress, final SocketAddress localAddress) {
    final ChannelFuture regFuture = initAndRegister();                   // * → Phase 2-3 step 4 + Phase 4
    final Channel channel = regFuture.channel();

    if (regFuture.isDone()) {
        if (!regFuture.isSuccess()) {
            return regFuture;                                             // registration failed
        }
        return doResolveAndConnect0(channel, remoteAddress, localAddress, channel.newPromise());   // * → step 3b
    } else {
        // async registration — add listener to connect once register completes
        final PendingRegistrationPromise promise = new PendingRegistrationPromise(channel);
        regFuture.addListener(future -> {
            Throwable cause = future.cause();
            if (cause != null) {
                promise.setFailure(cause);
            } else {
                promise.registered();
                doResolveAndConnect0(channel, remoteAddress, localAddress, promise);
            }
        });
        return promise;
    }
}
```

**Trigger**: inside `connect(...)`.
**Return**: connect's `ChannelFuture`.
**Side effects**: none; orchestrates register-then-connect.
**Semantics**: similar to server `doBind`, but `doBind0` is replaced by `doResolveAndConnect0`. NIO's registration is usually fast, so `regFuture.isDone()` is typically true, taking the synchronous branch. The async branch uses `PendingRegistrationPromise` whose `registered()` is called before the listener fires, ensuring subsequent `connect` runs on a registered channel.

#### 3b. `doResolveAndConnect0` internals: resolve + doConnect

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
private ChannelFuture doResolveAndConnect0(final Channel channel, SocketAddress remoteAddress,
                                           final SocketAddress localAddress, final ChannelPromise promise) {
    try {
        if (disableResolver) {
            doConnect(remoteAddress, localAddress, promise);             // * → step 3c
            return promise;
        }

        final EventLoop eventLoop = channel.eventLoop();
        AddressResolver<SocketAddress> resolver;
        try {
            resolver = ExternalAddressResolver.getOrDefault(externalResolver).getResolver(eventLoop);
        } catch (Throwable cause) {
            channel.close();
            return promise.setFailure(cause);
        }

        if (!resolver.isSupported(remoteAddress) || resolver.isResolved(remoteAddress)) {
            // Address already resolved (e.g., direct InetSocketAddress) or resolver doesn't support — connect directly
            doConnect(remoteAddress, localAddress, promise);             // * → step 3c
            return promise;
        }

        final Future<SocketAddress> resolveFuture = resolver.resolve(remoteAddress);

        if (resolveFuture.isDone()) {
            final Throwable resolveFailureCause = resolveFuture.cause();
            if (resolveFailureCause != null) {
                channel.close();
                promise.setFailure(resolveFailureCause);
            } else {
                doConnect(resolveFuture.getNow(), localAddress, promise);
            }
            return promise;
        }

        // Wait until the name resolution is finished.
        resolveFuture.addListener((FutureListener<SocketAddress>) future -> {
            if (future.cause() != null) {
                channel.close();
                promise.setFailure(future.cause());
            } else {
                doConnect(future.getNow(), localAddress, promise);
            }
        });
    } catch (Throwable cause) {
        promise.tryFailure(cause);
    }

    return promise;
}
```

**Trigger**: inside `doResolveAndConnect`.
**Return**: none; notified via promise.
**Side effects**: may trigger address resolution, then calls `doConnect` when done.
**Semantics**: `doResolveAndConnect0` adds an "address resolution" step (`AddressResolver`), supporting unresolved addresses like `InetSocketAddress.createUnresolved`. If the user passes an already-resolved `InetSocketAddress` (e.g., `new InetSocketAddress("127.0.0.1", 8080)`), `resolver.isResolved` returns true, and `doConnect` is called directly — no DNS lookup. In our example, the user passes a string `"127.0.0.1"`, which Bootstrap wraps as `InetSocketAddress.createUnresolved("127.0.0.1", 8080)`; the resolver then resolves it (synchronous and immediate for IP strings).

#### 3c. `doConnect(remoteAddress, localAddress, connectPromise)`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
private static void doConnect(
        final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise connectPromise) {

    final Channel channel = connectPromise.channel();
    channel.eventLoop().execute(new Runnable() {                          // * serialize connect onto EL thread
        @Override
        public void run() {
            if (localAddress == null) {
                channel.connect(remoteAddress, connectPromise);
            } else {
                channel.connect(remoteAddress, localAddress, connectPromise);
            }
            connectPromise.addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
        }
    });
}
```

**Trigger**: inside `doResolveAndConnect0`.
**Return**: none; notified via promise.
**Side effects**: submits `channel.connect` task to EL thread.
**Semantics**: similar to server `doBind0`, but `channel.bind` is replaced by `channel.connect`. `channel.eventLoop()` returns the EL bound in Phase 4. `execute` serializes the connect task onto the EL thread, ensuring `doConnect` runs on the EL thread. `CLOSE_ON_FAILURE` listener: if connect fails, automatically close the channel. `channel.connect(...)` flows outbound through the pipeline and reaches `unsafe.connect`.

#### 4. `B -> AB: initAndRegister()` (inherited from AbstractBootstrap)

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
        if (channel.isRegistered()) channel.close();
        else                        channel.unsafe().closeForcibly();
    }
    return regFuture;
}
```

**Trigger**: inside `doResolveAndConnect`.
**Return**: the register `ChannelFuture`.
**Side effects**: three steps executed (create, init, register).
**Semantics**: identical to server — the core dispatch point of the bootstrap flow. Three steps separated: create/init on the user thread, register hands the channel to the EL.

#### 5. `AB -> SC: channelFactory.newChannel()` (reflective new NioSocketChannel)

**Execution**:
```java
// io/netty/channel/ReflectiveChannelFactory.java
@Override
public T newChannel() {
    try {
        return constructor.newInstance();                                 // * reflective call to NioSocketChannel()
    } catch (Throwable t) {
        throw new ChannelException("Unable to create Channel from class " + constructor.getDeclaringClass(), t);
    }
}
```

**Trigger**: `channelFactory.newChannel()` in `initAndRegister`.
**Return**: `NioSocketChannel` instance.
**Side effects**: none; just object creation.
**Semantics**: reflection is used instead of `new NioSocketChannel()`, so `AbstractBootstrap` doesn't depend on the concrete channel class.

#### 6. `SC -> SC: newChannel() -> JDK SocketChannel; configureBlocking(false)`

**Execution**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
public NioSocketChannel() {
    this(DEFAULT_SELECTOR_PROVIDER);                                      // = SelectorProvider.provider()
}
public NioSocketChannel(SelectorProvider provider) {
    this(provider, (SocketProtocolFamily) null);
}
public NioSocketChannel(SelectorProvider provider, SocketProtocolFamily family) {
    this(newChannel(provider, family));
}
private static SocketChannel newChannel(SelectorProvider provider, SocketProtocolFamily family) {
    try {
        SocketChannel channel = SelectorProviderUtil.newChannel(OPEN_SOCKET_CHANNEL_WITH_FAMILY, provider, family);
        return channel == null ? provider.openSocketChannel() : channel;   // * JDK SocketChannel.open()
    } catch (IOException e) {
        throw new ChannelException("Failed to open a socket.", e);
    }
}
```

**Trigger**: `newChannel()` reflectively calls `NioSocketChannel()`.
**Return**: JDK `SocketChannel` instance (not yet connected).
**Side effects**: a JDK file descriptor is opened.
**Semantics**: similar to server's `NioServerSocketChannel.newChannel`, but opens a `SocketChannel` instead of `ServerSocketChannel`.

#### 7. `SC -> AN: super(parent, socket) — AbstractNioByteChannel -> AbstractNioChannel — store ch, readInterestOp=OP_READ`

**Execution**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
public NioSocketChannel(Channel parent, SocketChannel socket) {
    super(parent, socket);                                                // * AbstractNioByteChannel
    config = new NioSocketChannelConfig(this, socket.socket());
}

// io/netty/channel/nio/AbstractNioByteChannel.java
protected AbstractNioByteChannel(Channel parent, SelectableChannel ch) {
    super(parent, ch, SelectionKey.OP_READ);                             // * hardcoded OP_READ
}

// io/netty/channel/nio/AbstractNioChannel.java
protected AbstractNioChannel(Channel parent, SelectableChannel ch, int readOps) {
    this(parent, ch, NioIoOps.valueOf(readOps));                          // OP_READ(1) -> NioIoOps.READ
}

protected AbstractNioChannel(Channel parent, SelectableChannel ch, NioIoOps readOps) {
    super(parent);                                                        // * AbstractChannel ctor — creates pipeline
    this.ch = ch;                                                        // * store the JDK SocketChannel
    this.readInterestOp = ObjectUtil.checkNotNull(readOps, "readOps").value;   // * store 1 (OP_READ)
    this.readOps = readOps;                                              // * store NioIoOps.READ
    try {
        ch.configureBlocking(false);                                     // * must be non-blocking for selector
    } catch (IOException e) {
        try { ch.close(); } catch (IOException e2) { ... }
        throw new ChannelException("Failed to enter non-blocking mode.", e);
    }
}
```

**Trigger**: `NioSocketChannel(Channel parent, SocketChannel socket)` constructor calls `super(parent, socket)`.
**Return**: none (constructor).
**Side effects**:
- `AbstractNioChannel.ch = JDK SocketChannel` (later returned by `javaChannel()`)
- `AbstractNioChannel.readInterestOp = 1` (OP_READ int value)
- `AbstractNioChannel.readOps = NioIoOps.READ`
- JDK channel set to non-blocking mode
- `AbstractChannel` parent constructor created `ChannelPipeline` (`pipeline` field)
**Semantics**: **Key difference**: server `NioServerSocketChannel` directly passes `SelectionKey.OP_ACCEPT`; client `NioSocketChannel` indirectly passes `SelectionKey.OP_READ` via `AbstractNioByteChannel`. `AbstractNioByteChannel` is the "byte-reading" channel abstraction (vs server's "message-reading" `AbstractNioMessageChannel`); it hardcodes `OP_READ` because byte-type channels always read. `configureBlocking(false)` must be called before registering to a selector, otherwise JDK throws `IllegalBlockingModeException`.

#### 8. `B -> B: init(channel)` → `B -> PL: addLast(config.handler())`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
@Override
void init(Channel channel) throws Throwable {
    ChannelPipeline p = channel.pipeline();
    p.addLast(config.handler());                                          // * directly install user's handler

    setChannelOptions(channel, newOptionsArray(), logger);
    setAttributes(channel, newAttributesArray());
    Collection<ChannelInitializerExtension> extensions = getInitializerExtensions();
    if (!extensions.isEmpty()) {
        for (ChannelInitializerExtension extension : extensions) {
            try {
                extension.postInitializeClientChannel(channel);
            } catch (Exception e) {
                logger.warn("Exception thrown from postInitializeClientChannel", e);
            }
        }
    }
}
```

**Trigger**: `init(channel)` in `initAndRegister`.
**Return**: none.
**Side effects**:
- `config.handler()` added to the pipeline — typically the user's `ChannelInitializer`
- `option` and `attr` applied to channel
**Semantics**: **Difference from server**: server `init` uses `ChannelInitializer` to wrap, installing server-channel-level handler and queuing `ServerBootstrapAcceptor` in `initChannel`; client `init` directly `addLast(config.handler())` since there's no acceptor. If the user's `handler` is a `ChannelInitializer`, its `initChannel` still waits for channel registration (Phase 4 step 12's `invokeHandlerAddedIfNeeded`).

#### 9. `AB -> BG: group().register(channel)` → `BG -> EL: chooser.next().register(channel)`

**Execution**:
```java
// at the end of initAndRegister
final ChannelFuture regFuture = config().group().register(channel);

// config().group() returns Bootstrap.group
// group.register(channel) chain:
//   MultiThreadIoEventLoopGroup doesn't override register(Channel); inherits from MultithreadEventLoopGroup:
//     public ChannelFuture register(Channel channel) {
//         return next().register(channel);    // next() picks an EL via chooser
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
**Semantics**: `chooser.next()` picks an EL round-robin. `unsafe().register(this, promise)` is the key call that binds the channel to the EventLoop — entering Phase 4.

### Phase end state

| Field / resource | State |
|---|---|
| `NioSocketChannel.ch` | JDK `SocketChannel` (open, non-blocking, not connected) |
| `AbstractNioChannel.readInterestOp` | `SelectionKey.OP_READ` (1), stored but unused |
| `AbstractNioChannel.readOps` | `NioIoOps.READ`, stored but unused |
| `AbstractNioChannel.registration` | null (not registered yet) |
| `channel.pipeline()` | contains user's `handler` (possibly `ChannelInitializer`) |
| `channel.eventLoop` | null (not bound yet) |

---

## Phase 4: register to EventLoop & Selector

### Phase overview

- **Start**: `AbstractUnsafe.register(this, promise)` is called; the channel is about to bind to the EventLoop.
- **End**: JDK `SelectionKey` is created and lives on the EL selector with `interestOps=0`; pipeline fires `channelRegistered`, but `channelActive` is not fired (channel not connected yet).
- **Key actions**:
  1. Bind the channel to the EventLoop; serialize onto the EL thread (if not already on it).
  2. `register0` calls `doRegister`, which passes `AbstractNioUnsafe` (acting as `IoHandle`) to `IoEventLoop.register`.
  3. `NioIoHandler.register` creates `DefaultNioRegistration`, calling JDK `SelectableChannel.register(selector, 0, this)`.
  4. After registration, `register0`'s listener fires `invokeHandlerAddedIfNeeded` (runs user's `ChannelInitializer.initChannel`, if used) and `fireChannelRegistered`.
- **Thread switch**: steps 1-2 may run on the user thread; from step 3 onward, on the EL thread.
- **Difference from server**: none; identical.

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
        promise.setFailure(...);
        return;
    }

    AbstractChannel.this.eventLoop = eventLoop;                           // * channel permanently bound to this EL thread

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
            ...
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
- Clear `ChannelHandlerContext.contextExecutor` on all pipeline contexts
**Semantics**: identical to server. **EventLoop binding is permanent** — once a channel is bound to an EL, all subsequent operations run on that EL thread, no synchronization needed. **Thread switch point** — if the current thread is not the EL thread (common, user thread calling `connect`), take the `else` branch with `eventLoop.execute(...)`. This `execute` is also **the lazy-start trigger for the EL thread**.

#### 2. `AU -> AU: assign eventLoop field; if inEventLoop: register0; else: execute(register0)`

**Note**: see step 1's code. **This is the key handoff from the user thread to the EL thread.**

#### 3. `AU -> AU: register0(promise)`

**Execution**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void register0(ChannelPromise promise) {
    if (!promise.setUncancellable() || !ensureOpen(promise)) {
        return;
    }

    ChannelPromise registerPromise = newPromise();
    boolean firstRegistration = neverRegistered;
    registerPromise.addListener(future -> {
        if (future.isSuccess()) {
            neverRegistered = false;
            registered = true;

            pipeline.invokeHandlerAddedIfNeeded();                       // * → step 12

            safeSetSuccess(promise);
            pipeline.fireChannelRegistered();                            // * fire channelRegistered

            if (isActive()) {                                            // not connected yet -> isActive()=false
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
**Semantics**: identical to server. `register0` separates "registration" from "event firing". **Order matters**: `invokeHandlerAddedIfNeeded` first (runs `ChannelInitializer.initChannel`, installing business handlers), then `safeSetSuccess(promise)` (at which point user listeners may fire pipeline events — handlers must be ready), then `fireChannelRegistered`. `isActive()` is false here (not connected), so `fireChannelActive` is skipped. Phase 5's `connect` will fire it once `isActive()` becomes true.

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
**Side effects**: passes `AbstractNioUnsafe` as `IoHandle` to `IoEventLoop.register`; on success, stores `registration` field; sets promise to success.
**Semantics**: identical to server. **Key of the 4.2 IoHandle abstraction.** `AbstractNioUnsafe` simultaneously implements `NioUnsafe` and `NioIoHandle`; `selectableChannel()` returns the JDK `SelectableChannel` held by the channel. This decoupling lets the same `IoEventLoop` implementation host different IO strategies (NIO/Epoll/IoUring).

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

    @Override
    public void handle(IoRegistration registration, IoEvent event) {
        // see Phase 5 step 5b and Phase 6 step 4
    }
    ...
}
```

**Trigger**: `doRegister` calls `((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())`.
**Return**: `Future<IoRegistration>`, set to success on registration completion.
**Side effects**: none; passes `AbstractNioUnsafe` as `IoHandle` to `IoEventLoop`.
**Semantics**: identical to server.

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
**Semantics**: identical to server.

#### 7. `EL -> NH: ioHandler.register(handle)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public IoRegistration register(IoHandle handle) throws Exception {
    NioIoHandle nioHandle = nioHandle(handle);
    NioIoOps ops = NioIoOps.NONE;                                        // * initial interestOps = 0
    boolean selected = false;
    for (;;) {
        try {
            IoRegistration registration =
                    new DefaultNioRegistration(executor, nioHandle, ops, unwrappedSelector());   // * → steps 8-9
            handle.registered();
            return registration;
        } catch (CancelledKeyException e) {
            if (!selected) { selectNow(); selected = true; }
            else throw e;
        }
    }
}
```

**Trigger**: `registerForIo0` calls `ioHandler.register(handle)`.
**Return**: `IoRegistration` (actually `DefaultNioRegistration`).
**Side effects**:
- Initial `ops = NioIoOps.NONE` (0), no events watched
- On `CancelledKeyException` (a JDK bug), `selectNow` clears and retries once
**Semantics**: identical to server. **Why initial `interestOps=0`**: when the channel is registered to the selector, the pipeline is not ready yet (`invokeHandlerAddedIfNeeded` hasn't run). If `OP_READ` is watched now, data would arrive but handlers may not be ready. So Netty uses two steps: register without listening, then submit `OP_READ` on `channelActive -> doBeginRead` in Phase 5.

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
        handle.handle(this, NioIoOps.eventOf(ready));                    // * → Phase 5 step 5b / Phase 6 step 4
    }
    ...
}
```

**Trigger**: `NioIoHandler.register` calls `new DefaultNioRegistration(...)`.
**Return**: `DefaultNioRegistration` instance.
**Side effects**: **JDK `SelectionKey` created and lives on the selector**.
- `key` field points to this SelectionKey
- attachment is `this` (DefaultNioRegistration itself) — `processSelectedKey` retrieves it via `k.attachment()` later
**Semantics**: identical to server. Three parameters:
- `selector`: the JDK `Selector` owned by this EL thread
- `initialOps.value` = 0
- `this` (attachment): DefaultNioRegistration itself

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
**Semantics**: wraps `DefaultNioRegistration` as `IoRegistrationWrapper` (an `IoRegistration` impl) as the Future's result.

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
**Side effects**: `AbstractNioChannel.registration = IoRegistrationWrapper(DefaultNioRegistration)`.
**Semantics**: identical to server.

#### 12. `AU -> PL: invokeHandlerAddedIfNeeded() — triggers ChannelInitializer.initChannel (if user used ChannelInitializer)`

**Execution** (register0's listener fires):
```java
pipeline.invokeHandlerAddedIfNeeded();                                  // * triggers handlerAdded -> ChannelInitializer.initChannel (if used)
```

**Trigger**: register0's listener calls `invokeHandlerAddedIfNeeded`.
**Return**: none.
**Side effects**:
- `handlerAdded` fired on all pipeline handlers
- If the user's `handler` is a `ChannelInitializer`, it runs `initChannel` to install business handlers, then self-removes
**Semantics**: similar to server, but client `Bootstrap.init` already directly installed `config.handler()` (step 8). If the user's handler is a `ChannelInitializer`, this is when its `initChannel` runs.

#### 13. `AU -> PL: fireChannelRegistered()`

**Execution**:
```java
safeSetSuccess(promise);
pipeline.fireChannelRegistered();                                       // * fire channelRegistered inbound down the pipeline
```

**Trigger**: register0's listener.
**Return**: none.
**Side effects**: `channelRegistered` event propagates inbound down the pipeline; each `ChannelInboundHandler.channelRegistered` is called.
**Semantics**: identical to server. User handlers can do post-registration initialization in `channelRegistered`. Note the channel is not connected yet; `isActive()` is false.

#### 14. note: `isActive() == false`, channelActive NOT fired here

**Execution**:
```java
if (isActive()) {                                                       // not connected yet -> isActive()=false
    if (firstRegistration) {
        pipeline.fireChannelActive();                                   // * skipped (condition not met)
    } else if (config().isAutoRead()) {
        beginRead();
    }
}
```

**Note**: `isActive()` is false here (`NioSocketChannel.isActive()` = `ch.isOpen() && ch.isConnected()`, channel not connected). `channelActive` fires only in Phase 5's `connect` after `isActive()` becomes true.

### Phase end state

| Field / resource | State |
|---|---|
| `AbstractChannel.eventLoop` | EL (permanent binding) |
| `AbstractNioChannel.registration` | `IoRegistrationWrapper(DefaultNioRegistration)` |
| JDK `SelectionKey` | created, lives on EL selector, `interestOps=0` |
| `SelectionKey.attachment` | `DefaultNioRegistration` itself |
| `ChannelPipeline` | `config.handler()` installed (if `ChannelInitializer`, ran `initChannel` and self-removed) |
| `neverRegistered` | false |
| `registered` | true |
| `isActive()` | false (not connected) |
| EventLoop worker thread | started, running `SingleThreadIoEventLoop.run()` main loop |

---

## Phase 5: connect + channelActive

### Phase overview

- **Start**: `doResolveAndConnect` sees `regFuture.isDone() == true`, calls `doResolveAndConnect0` → `doConnect`.
- **End**: TCP connection established, `isActive()` becomes true, `channelActive` fired, `OP_READ` submitted to the selector.
- **Key actions**:
  1. `doConnect` serializes the connect task onto the EL thread.
  2. `AbstractNioUnsafe.connect` calls `doConnect` (JDK `SocketChannel.connect`, non-blocking).
  3. If connected immediately (`doConnect` returns true): directly `fulfillConnectPromise` → `fireChannelActive` → `doBeginRead` → submit `OP_READ`.
  4. If not connected immediately (`doConnect` returns false): submit `OP_CONNECT`, wait for selector; next select hits `OP_CONNECT` → `finishConnect` → `doFinishConnect` (JDK `SocketChannel.finishConnect`) → `fulfillConnectPromise` → `fireChannelActive` → `doBeginRead` → submit `OP_READ`.
- **Thread switch**: step 1 submits on the user thread; from step 2 onward, on the EL thread.
- **Difference from server**: server `bind` succeeds immediately (local operation); client `connect` is non-blocking and may need two steps (initiate + finishConnect), more complex.

### Trace

#### 1. `B -> EL: doConnect -> execute(() -> channel.connect(remoteAddress, promise))`

**Execution**:
```java
// io/netty/bootstrap/Bootstrap.java
private static void doConnect(
        final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise connectPromise) {

    final Channel channel = connectPromise.channel();
    channel.eventLoop().execute(new Runnable() {                          // * serialize connect onto EL thread
        @Override
        public void run() {
            if (localAddress == null) {
                channel.connect(remoteAddress, connectPromise);
            } else {
                channel.connect(remoteAddress, localAddress, connectPromise);
            }
            connectPromise.addListener(ChannelFutureListener.CLOSE_ON_FAILURE);
        }
    });
}
```

**Trigger**: `doResolveAndConnect0` (after address resolution completes).
**Return**: none; notified via promise.
**Side effects**: submits `channel.connect` task to EL thread.
**Semantics**: similar to server `doBind0`, but `channel.bind` is replaced by `channel.connect`. `channel.eventLoop()` returns the EL bound in Phase 4 step 1. `execute` serializes the connect task onto the EL thread, ensuring `doConnect` runs on the EL thread. `CLOSE_ON_FAILURE` listener: if connect fails, automatically close the channel. `channel.connect(...)` flows outbound through the pipeline and reaches `unsafe.connect`.

#### 2. `EL -> AU: unsafe().connect(remoteAddress, localAddress, promise)`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public final void connect(
        final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise promise) {
    // Don't mark the connect promise as uncancellable as in fact we can cancel it as it is using
    // non-blocking io.
    if (promise.isDone() || !ensureOpen(promise)) {
        return;
    }

    try {
        if (connectPromise != null) {
            // Already a connect in process.
            throw new ConnectionPendingException();
        }

        boolean wasActive = isActive();                                  // * false (not connected yet)
        if (doConnect(remoteAddress, localAddress)) {                    // * → step 3
            fulfillConnectPromise(promise, wasActive);                    // * connected immediately, → step 4
        } else {
            connectPromise = promise;                                     // * store promise for finishConnect
            requestedRemoteAddress = remoteAddress;

            // Schedule connect timeout.
            final int connectTimeoutMillis = config().getConnectTimeoutMillis();
            if (connectTimeoutMillis > 0) {
                connectTimeoutFuture = eventLoop().schedule(new Runnable() {   // * timeout timer
                    @Override
                    public void run() {
                        ChannelPromise connectPromise = AbstractNioChannel.this.connectPromise;
                        if (connectPromise != null && !connectPromise.isDone()
                                && connectPromise.tryFailure(new ConnectTimeoutException(
                                        "connection timed out after " + connectTimeoutMillis + " ms: " +
                                                remoteAddress))) {
                            close(voidPromise());
                        }
                    }
                }, connectTimeoutMillis, TimeUnit.MILLISECONDS);
            }

            promise.addListener(new ChannelFutureListener() {             // * listen for cancel
                @Override
                public void operationComplete(ChannelFuture future) {
                    // If the connect future is cancelled we also cancel the timeout and close the underlying socket.
                    if (future.isCancelled()) {
                        if (connectTimeoutFuture != null) {
                            connectTimeoutFuture.cancel(false);
                        }
                        connectPromise = null;
                        close(voidPromise());
                    }
                }
            });
        }
    } catch (Throwable t) {
        promise.tryFailure(annotateConnectException(t, remoteAddress));
        closeIfClosed();
    }
}
```

**Trigger**: pipeline propagates `connect` outbound to the head context, which calls `unsafe.connect`.
**Return**: none; notified via promise.
**Side effects**:
- `wasActive` records pre-connect active state (false)
- Calls `doConnect`; based on return value, takes one of two paths
- If not connected: stores `connectPromise`, `requestedRemoteAddress`; starts `connectTimeoutFuture` timer (`ConnectTimeoutException`); attaches cancel listener
**Semantics**: **This is the core method of client connect.** `doConnect` returns true if connected immediately (local connection or fast connect) → directly `fulfillConnectPromise`; returns false if non-blocking connect is in progress → wait for `OP_CONNECT` ready, then `finishConnect`. `connectTimeoutMillis` (default 30s) is the connection timeout; on timeout, fail the promise with `ConnectTimeoutException` and close the channel. The `cancel` listener handles user-initiated cancel.

#### 3. `AU -> SC: doConnect(remoteAddress, localAddress) — SocketUtils.connect(javaChannel(), remote); if !connected: addAndSubmit(NioIoOps.CONNECT)`

**Execution**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected boolean doConnect(SocketAddress remoteAddress, SocketAddress localAddress) throws Exception {
    if (localAddress != null) {
        doBind0(localAddress);                                           // if local address specified, bind first
    }

    boolean success = false;
    try {
        boolean connected = SocketUtils.connect(javaChannel(), remoteAddress);   // * JDK SocketChannel.connect (non-blocking)
        if (!connected) {
            addAndSubmit(NioIoOps.CONNECT);                              // * not connected, submit OP_CONNECT
        }
        success = true;
        return connected;
    } finally {
        if (!success) {
            doClose();                                                   // on failure, close
        }
    }
}

private void doBind0(SocketAddress localAddress) throws Exception {
    SocketUtils.bind(javaChannel(), localAddress);                       // JDK SocketChannel.bind
}
```

**Trigger**: `AbstractNioUnsafe.connect` calls `doConnect(remoteAddress, localAddress)`.
**Return**: true (connected immediately), false (non-blocking connect in progress).
**Side effects**:
- If `localAddress` specified, `doBind0` binds the channel to the local address first
- JDK `SocketChannel.connect` initiates TCP three-way handshake (non-blocking, may return before connected)
- If not connected, `addAndSubmit(NioIoOps.CONNECT)` submits `OP_CONNECT` to the selector
**Semantics**: **Core of non-blocking connect**: JDK `SocketChannel.connect` in non-blocking mode returns immediately:
- Returns true: connection established (typically local loopback or previously connected)
- Returns false: connection in progress, requires `finishConnect` to confirm later
`addAndSubmit(NioIoOps.CONNECT)` makes the selector watch `OP_CONNECT`; when TCP three-way handshake completes, the selector reports ready. The `finally` block's `doClose` ensures the channel is closed on exception, avoiding FD leak.

#### 4. (alt: connected immediately) `AU -> AU: fulfillConnectPromise(promise, wasActive); isActive()=true -> fireChannelActive()`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
private void fulfillConnectPromise(ChannelPromise promise, boolean wasActive) {
    if (promise == null) {
        // Closed via cancellation and the promise has been notified already.
        return;
    }

    // Get the state as trySuccess() may trigger an ChannelFutureListener that will close the Channel.
    // We still need to ensure we call fireChannelActive() in this case.
    boolean active = isActive();                                         // * true (connected)

    // trySuccess() will return false if a user cancelled the connection attempt.
    boolean promiseSet = promise.trySuccess();                           // * set promise to success

    // Regardless if the connection attempt was cancelled, channelActive() event should be triggered,
    // because what happened is what happened.
    if (!wasActive && active) {
        pipeline().fireChannelActive();                                  // * fire channelActive
    }

    // If a user cancelled the connection attempt, close the channel, which is followed by channelInactive().
    if (!promiseSet) {
        close(voidPromise());                                            // user cancelled — close
    }
}
```

**Trigger**: when `doConnect` returns true, `AbstractNioUnsafe.connect` calls `fulfillConnectPromise(promise, wasActive)`.
**Return**: none; `promise.trySuccess()` notifies the user's listener.
**Side effects**:
- `promise.trySuccess()` notifies the user that connect succeeded
- `wasActive=false && active=true` → fire `channelActive`
**Semantics**: **This is the unified completion method for connect success** (called both for immediate connect and after finishConnect). `trySuccess` returns false if the user cancelled the promise before connect completed; in this case `channelActive` is still fired (because the connection was indeed established), but `close` is called immediately after. The `!wasActive && active` check avoids duplicate `channelActive` firing.

#### 5. (alt: not connected immediately) `AU -> NH: addAndSubmit(NioIoOps.CONNECT) — key.interestOps |= OP_CONNECT`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // currently 0
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // 0 | OP_CONNECT = OP_CONNECT
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

`registration().submit(...)` lands in `DefaultNioRegistration.submit`:
```java
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // * JDK key.interestOps(OP_CONNECT)
    return v;
}
```

**Trigger**: `doConnect` calls `addAndSubmit(NioIoOps.CONNECT)`.
**Return**: the new ops value.
**Side effects**: **JDK `SelectionKey.interestOps = OP_CONNECT`**, the selector is now watching for connect completion.
**Semantics**: same mechanism as server's `doBeginRead` submitting `OP_ACCEPT`, but here it submits `OP_CONNECT` (8). The selector watches `OP_CONNECT`; when TCP three-way handshake completes and the socket is writable, the selector reports `OP_CONNECT` ready.

#### 5b. (alt: not connected immediately, subsequent selector hits OP_CONNECT) `NH -> NAU: AbstractNioUnsafe.handle — (readyOps & CONNECT) -> finishConnect()`

**Execution**: the EL main loop (see Phase 6 steps 1-4 for details) selects and hits `OP_CONNECT`. `processSelectedKey` retrieves the `DefaultNioRegistration` via attachment, calls `handle(k.readyOps())`, eventually landing in `AbstractNioUnsafe.handle`:

```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public void handle(IoRegistration registration, IoEvent event) {
    try {
        NioIoEvent nioEvent = (NioIoEvent) event;
        NioIoOps nioReadyOps = nioEvent.ops();

        if (nioReadyOps.contains(NioIoOps.CONNECT)) {                    // * OP_CONNECT ready
            removeAndSubmit(NioIoOps.CONNECT);                           // * remove OP_CONNECT
            unsafe().finishConnect();                                    // * → step 5c
        }

        if (nioReadyOps.contains(NioIoOps.WRITE)) {
            forceFlush();
        }

        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // usually OP_CONNECT doesn't come with READ
        }
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**Trigger**: EL main loop's `processSelectedKey` calls `registration.handle(readyOps)`.
**Return**: none.
**Side effects**: none; dispatches based on readyOps.
**Semantics**: **This is the callback point for connect completion.** When the selector reports `OP_CONNECT` ready, first `removeAndSubmit(NioIoOps.CONNECT)` removes `OP_CONNECT` (otherwise the selector would keep reporting it), then calls `finishConnect` to confirm the connection.

#### 5c. `NAU -> SC: doFinishConnect() — javaChannel().finishConnect()`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public final void finishConnect() {
    // Note this method is invoked by the event loop only if the connection attempt was
    // neither cancelled nor timed out.
    assert eventLoop().inEventLoop();

    try {
        boolean wasActive = isActive();                                  // false (not yet truly connected)
        doFinishConnect();                                               // * → step 5d
        fulfillConnectPromise(connectPromise, wasActive);                // * → step 4 (same as immediate-connect branch)
    } catch (Throwable t) {
        fulfillConnectPromise(connectPromise, annotateConnectException(t, requestedRemoteAddress));
    } finally {
        if (connectTimeoutFuture != null) {
            connectTimeoutFuture.cancel(false);                          // cancel timeout timer
        }
        connectPromise = null;
    }
}
```

```java
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected void doFinishConnect() throws Exception {
    if (!javaChannel().finishConnect()) {
        throw new UnsupportedOperationException("finishConnect is not supported for " + getClass().getName());
    }
}
```

**Trigger**: `AbstractNioUnsafe.handle` calls `unsafe().finishConnect()`.
**Return**: none; notified via `connectPromise`.
**Side effects**:
- `wasActive = isActive()` (false)
- `doFinishConnect` calls JDK `SocketChannel.finishConnect` to confirm the connection
- `fulfillConnectPromise` fires `channelActive` and sets the promise to success
- Cancels `connectTimeoutFuture`
- `connectPromise = null` (cleanup)
**Semantics**: **Confirmation step for non-blocking connect.** JDK `SocketChannel.finishConnect` in non-blocking mode:
- Returns true: connection established
- Returns false: connection still in progress (here throws `UnsupportedOperationException`, because Netty expects it to always return true — selector reporting `OP_CONNECT` ready means the connection is established)
`fulfillConnectPromise` is the same method as the immediate-connect branch (step 4); from here the two paths converge.

#### 5d. `NAU -> NAU: fulfillConnectPromise(promise, wasActive); isActive()=true -> fireChannelActive()`

**Note**: see step 4. Both immediate-connect and finishConnect call `fulfillConnectPromise`, firing `channelActive`.

#### 6. `PL -> AU/NAU: head.channelActive -> beginRead()`

**Execution**: `fireChannelActive` propagates inbound to the head context, which calls `channel.beginRead()`:

```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void beginRead() {
    assertEventLoop();

    try {
        doBeginRead();                                                   // * → step 7
    } catch (final Exception e) {
        invokeLater(() -> pipeline.fireExceptionCaught(e));
        close(voidPromise());
    }
}
```

**Trigger**: the head context calls `channel.beginRead()` in `channelActive`.
**Return**: none.
**Side effects**: none; just calls `doBeginRead`.
**Semantics**: identical to server. The head context automatically calls `beginRead` on `channelActive`, so the channel starts watching read events. With `autoRead` defaulting to true, reading always starts automatically.

#### 7. `AU -> AN: doBeginRead()`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
@Override
protected void doBeginRead() throws Exception {
    IoRegistration registration = this.registration;
    if (registration == null || !registration.isValid()) {
        return;
    }

    readPending = true;

    addAndSubmit(readOps);                                                // * submit OP_READ
}
```

**Trigger**: `AbstractUnsafe.beginRead` calls `doBeginRead`.
**Return**: none.
**Side effects**: `readPending = true`, marking a pending read.
**Semantics**: `readOps` is `NioIoOps.READ` stored during `AbstractNioChannel` construction (see Phase 2-3 step 7, passed in by `AbstractNioByteChannel`). `addAndSubmit` submits it to the registration so the selector watches `OP_READ`.

#### 8. `AN -> NH: registration.submit(OP_READ) — addAndSubmit(readOps)`

**Execution**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // currently 0 (immediate connect) or OP_CONNECT removed
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // interestOps | OP_READ
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

**Trigger**: `doBeginRead` calls `addAndSubmit(readOps)`.
**Return**: none.
**Side effects**: no field changes; computes new ops and submits to registration.
**Semantics**: `selectionKey().interestOps()` returns current ops (0 or previously submitted value). `NioIoOps.valueOf(interestOps).with(addOps)` computes new ops = `interestOps | OP_READ`. Then `registration().submit(...)` lands in `DefaultNioRegistration.submit`.

#### 9. `NH -> JDK: key.interestOps(OP_READ)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // * JDK key.interestOps(OP_READ)
    return v;
}
```

**Trigger**: `addAndSubmit` calls `registration().submit(...)`.
**Return**: the new ops value (`OP_READ` = 1).
**Side effects**: **JDK `SelectionKey.interestOps` includes `OP_READ`**, the selector is now watching for read events.
**Semantics**: identical to server. From this moment, when the selector detects `OP_READ` ready (peer sent data) during `select`, it adds this key to selectedKeys, which Phase 6's `processSelectedKeys` will handle.

### Phase end state

| Field / resource | State |
|---|---|
| JDK `SocketChannel` | connected to peer, TCP three-way handshake complete |
| `isActive()` | true |
| JDK `SelectionKey.interestOps` | `OP_READ` (1) (if non-blocking connect path, `OP_CONNECT` already removed) |
| `readPending` | true |
| `connectPromise` | null (cleaned up) |
| `connectTimeoutFuture` | null (cancelled) |
| pipeline state | `channelActive` fired, all handlers ready |
| user code | `b.connect(...).sync()` returned; `f.channel().closeFuture().sync()` blocks waiting for close |

---

## Phase 6: business read on client channel

### Phase overview

- **Start**: peer sends data, EL selector hits `OP_READ`.
- **End**: bytes delivered to business handlers via `fireChannelRead`; business handler processes and calls `ctx.writeAndFlush` to send a response (entering Phase 7).
- **Key actions**:
  1. `SingleThreadIoEventLoop.run` loops between `runIo` and `runAllTasks`.
  2. `NioIoHandler.run` uses `selectStrategy` to decide select policy, calls `selector.select(timeout)`.
  3. `processSelectedKeys` iterates ready keys, calling `processSelectedKey` for each.
  4. `processSelectedKey` gets `DefaultNioRegistration` via attachment, calls `handle(readyOps)`.
  5. `DefaultNioRegistration.handle` calls `AbstractNioUnsafe.handle`, dispatching to `read()` based on ops.
  6. `NioByteUnsafe.read` loops reading bytes into `ByteBuf`, passing them to pipeline via `fireChannelRead`.
- **Difference from server**: server Phase 6 is the accept loop (`NioMessageUnsafe.read` accepting new connections); client Phase 6 reads bytes directly (`NioByteUnsafe.read`). The client has no "accept child channel then hand off to worker" step; all read/write happens on this single channel.

### Trace

#### 1. note: EL main loop — `SingleThreadIoEventLoop.run()`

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
            ioHandler.prepareToDestroy();
        }
        runAllTasks(maxTaskProcessingQuantumNs);                         // * run normal tasks
    } while (!confirmShutdown() && !canSuspend());                       // * exit condition
}
```

**Trigger**: EventLoop thread enters after lazy-start (Phase 4 step 1's `execute` triggered it).
**Return**: none; thread runs until `confirmShutdown()` returns true or `canSuspend()` returns true.
**Side effects**: no field changes; loops IO and tasks.
**Semantics**: identical to server. Netty's event loop pattern — IO and tasks alternate. `runIo` handles selector-ready events, `runAllTasks` runs queued normal tasks.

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
**Semantics**: identical to server.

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
                    select(context, wakenUp.getAndSet(false));            // * block on the JDK selector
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
**Semantics**: identical to server. `selectStrategy.calculateStrategy` decides policy: `CONTINUE` (idle spin, return), `SELECT` (call select to block). `wakenUp` AtomicBoolean reduces `selector.wakeup()` calls (an expensive syscall).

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
            selectedKeys.reset(i + 1);
            selectAgain();
            i = -1;
        }
    }
    return handled;
}
```

**Trigger**: `NioIoHandler.run` calls `processSelectedKeys()`.
**Return**: number of keys handled.
**Side effects**: iterates the `selectedKeys.keys` array, calling `processSelectedKey` for each.
**Semantics**: identical to server. `needsToSelectAgain` is set true in `DefaultNioRegistration.cancel` when `cancelledKeys` exceeds `CLEANUP_INTERVAL`, forcing a re-select to clean the selector's internal cache.

#### 7. `NH -> NH: processSelectedKey(k) — registration.handle(readyOps)`

**Execution**:
```java
// io/netty/channel/nio/NioIoHandler.java
private void processSelectedKey(SelectionKey k) {
    final DefaultNioRegistration registration = (DefaultNioRegistration) k.attachment();   // * stored in Phase 4 step 9
    if (!registration.isValid()) {
        try { registration.handle.close(); } catch (Exception e) { ... }
        return;
    }
    registration.handle(k.readyOps());                                  // * → step 8
}
```

**Trigger**: inside `processSelectedKeysOptimized`.
**Return**: none.
**Side effects**: none; gets attachment and calls `handle`.
**Semantics**: identical to server. The JDK `SelectionKey`'s attachment is the `DefaultNioRegistration` stored in Phase 4 step 9.

#### 8. `NH -> NAU: AbstractNioUnsafe.handle — NioByteUnsafe.read`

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

        if (nioReadyOps.contains(NioIoOps.CONNECT)) {                    // usually not (already removed after connect)
            removeAndSubmit(NioIoOps.CONNECT);
            unsafe().finishConnect();
        }

        if (nioReadyOps.contains(NioIoOps.WRITE)) {                      // OP_WRITE, used in Phase 7
            forceFlush();
        }

        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // * → step 9 (NioByteUnsafe.read)
        }
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**Trigger**: `DefaultNioRegistration.handle` calls `handle.handle(...)`.
**Return**: none.
**Side effects**: none; dispatches based on readyOps.
**Semantics**: same method as server, but takes the `READ` branch (server's server channel takes the `ACCEPT` branch). `NioIoOps.READ_AND_ACCEPT` is a composite mask of `READ | ACCEPT`; the client's readyOps contains `OP_READ`, hitting this branch and calling `read()` — for `NioSocketChannel` this is `NioByteUnsafe.read`.

#### 9. `alt readyOps & READ: NAU -> NAU: NioByteUnsafe.read()`

**Execution**:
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
            allocHandle.lastBytesRead(doReadBytes(byteBuf));             // * → step 10, JDK SocketChannel.read
            if (allocHandle.lastBytesRead() <= 0) {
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
            pipeline.fireChannelRead(byteBuf);                          // * → step 11
            byteBuf = null;                                              // prevent double release in finally
        } while (allocHandle.continueReading());

        allocHandle.readComplete();
        pipeline.fireChannelReadComplete();                             // → step 13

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
- Each `ByteBuf` passed to pipeline via `fireChannelRead`
- `fireChannelReadComplete` at the end
- EOF closes the channel
**Semantics**: identical to server's `NioByteUnsafe.read` (because the server's child channel is also `NioSocketChannel`, using the same `NioByteUnsafe`). Loops until `allocHandle.continueReading()` returns false (quota exhausted or buffer full). `allocHandle` is `AdaptiveRecvByteBufAllocator`'s handle, dynamically adjusting buffer size based on last read. `byteBuf = null` after fire is important — prevents double release in finally (the buffer is now owned by user handler).

#### 10. `loop read batch: NAU -> SC: doReadBytes(byteBuf) — javaChannel().read(byteBuf)`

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

#### 11. `NAU -> PL: fireChannelRead(byteBuf)`

**Execution**:
```java
// NioByteUnsafe.read
pipeline.fireChannelRead(byteBuf);                                      // * propagates inbound down the pipeline
```

**Trigger**: `NioByteUnsafe.read` after each successful read.
**Return**: none.
**Side effects**: `channelRead` event propagates inbound down the pipeline; business handler's `channelRead` is called.
**Semantics**: **This is the entry point for business handlers receiving data.** User processes bytes in `channelRead(byteBuf)` (e.g., decode, business logic, generate response). The `ByteBuf` ownership transfers to the user handler — the user must release it (`ReferenceCountUtil.release`) or pass it downstream (via `ctx.fireChannelRead`).

#### 12. `PL -> U: business handler.channelRead(msg)`

**Note**: business handler processes bytes in `channelRead`. Typical patterns:
- `ByteToMessageDecoder` decodes bytes to POJO
- `SimpleChannelInboundHandler` handles POJO
- After processing, calls `ctx.writeAndFlush(response)` to send response (enters Phase 7)

#### 13. `NAU -> PL: fireChannelReadComplete()`

**Execution**:
```java
// NioByteUnsafe.read end
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // * fire channelReadComplete
```

**Trigger**: end of `NioByteUnsafe.read`.
**Return**: none.
**Side effects**: `channelReadComplete` event propagates down the pipeline.
**Semantics**: indicates "this batch of read is done". Users can do batch processing here, e.g., flush accumulated responses.

### Phase end state

| Field / resource | State |
|---|---|
| client `SelectionKey.interestOps` | `OP_READ` (continuously watching) |
| `ChannelOutboundBuffer` | empty (if no write) or has unsent messages (if write occurred) |
| business traffic | continuous read/write until channel is closed |

---

## Phase 7: business write on client channel

### Phase overview

- **Start**: business handler calls `ctx.writeAndFlush(msg)` to send a response.
- **End**: message written to JDK `SocketChannel`; sets `OP_WRITE` if buffer is full, waiting for next writable notification.
- **Key actions**:
  1. `ctx.writeAndFlush(msg)` flows outbound through the pipeline, gets encoded, lands in `ChannelOutboundBuffer`.
  2. `flush` triggers `AbstractNioByteChannel.doWrite`, looping to write messages to JDK channel.
  3. Fully written messages are removed from buffer; if not fully written, sets `OP_WRITE`.
  4. Next select hits `OP_WRITE` → `forceFlush` retries.
- **Difference from server**: none. Both server child channel and client channel are `NioSocketChannel`, so the write path is identical.

### Trace

#### 1. `U -> PL: ctx.writeAndFlush(msg)`

**Note**: business handler calls `ctx.writeAndFlush(msg)` to send a response. The message flows **outbound** through the pipeline, through encoders (e.g., `MessageToByteEncoder` encodes POJO to ByteBuf), eventually calling `unsafe.write` to add to `ChannelOutboundBuffer`, then `unsafe.flush` triggers the actual write.

#### 2. `PL -> SC: AbstractNioByteChannel.doWrite(outboundBuffer) — javaChannel().write(...)`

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
                Integer.MAX_VALUE : doWriteInternal(in, msg);            // * → step 2b
    } while (msgCount > 0);
    in.progress(msgCount);

    if (msgCount > 0) {
        // not done — set OP_WRITE
        incompleteWrite(msgCount < 0);                                   // * → step 3
    }
}

// step 2b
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
        setOpWrite();                                                    // → step 3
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
**Semantics**: identical to server. `writeSpinCount` limits single-write loop iterations, preventing one channel from starving others. `doWriteBytes` calls `JDK SocketChannel.write(ByteBuffer)`. If it returns 0 (socket buffer full), `doWriteInternal` returns 0 → `msgCount` doesn't increase → loop exits → `incompleteWrite(true)` → `setOpWrite()` submits `OP_WRITE`.

#### 3. `alt write buffer full: SC -> NH: addAndSubmit(WRITE) — key.interestOps |= OP_WRITE`

**Execution**: see step 2's `setOpWrite` → `addAndSubmit(NioIoOps.WRITE)`, same mechanism as Phase 5 step 8 (`registration.submit` → `key.interestOps`). The difference is that this submits `OP_WRITE` (8).

#### 4. note: next select hits OP_WRITE -> forceFlush

**Note**: next time the EL selector hits `OP_WRITE`, control returns to `AbstractNioUnsafe.handle` (Phase 6 step 8), where `nioReadyOps.contains(NioIoOps.WRITE)` is true, calling `forceFlush()`:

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
| client `SelectionKey.interestOps` | `OP_READ` (normal), or `OP_READ | OP_WRITE` (when buffer full) |
| `ChannelOutboundBuffer` | empty after writing; contains unsent messages if write incomplete |
| business traffic | continuous read/write until channel is closed |

---

## Phase 8: close channel

### Phase overview

- **Start**: user or business handler calls `channel.close()` or `ctx.close()`.
- **End**: JDK channel closed, `SelectionKey` cancelled, pipeline fires `channelInactive` + `channelUnregistered`.
- **Key actions**:
  1. `AbstractUnsafe.close` sets `closeInitiated`, sets `outboundBuffer = null` to forbid further writes.
  2. `doClose0` calls `doClose` (`NioSocketChannel.doClose`), closing the JDK channel.
  3. `fireChannelInactiveAndDeregister` → `deregister` → `doDeregister`.
  4. `doDeregister` calls `registration.cancel()` → `key.cancel()`.
  5. pipeline fires `channelInactive` + `channelUnregistered`.
- **Difference from server**: none. `NioSocketChannel.doClose` is slightly more complex than `NioServerSocketChannel.doClose` (calls `super.doClose()` to handle `AbstractChannel` cleanup, then closes the JDK channel), but the core action is the same.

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
**Semantics**: identical to server. `StacklessClosedChannelException` is Netty's "stackless" exception — records only the class name without the stack, reducing overhead.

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
**Semantics**: identical to server. **Idempotent design** — `closeInitiated` prevents duplicate close. `outboundBuffer = null` is key — subsequent `write` checks `outboundBuffer == null` and fails directly. `prepareToClose()` returns null in NIO by default, but `NioSocketChannel` returns a dedicated executor when `SO_LINGER > 0` is configured.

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
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected void doClose() throws Exception {
    super.doClose();                                                     // AbstractNioByteChannel.doClose (handles half-close, etc.)
    javaChannel().close();                                               // * JDK SocketChannel.close()
}
```

**Trigger**: `AbstractUnsafe.close` calls `doClose0(promise)`.
**Return**: none; notified via promise.
**Side effects**: **JDK channel closed**, FD released.
**Semantics**: `NioSocketChannel.doClose` calls `super.doClose()` (handles half-close, `outputShutdown`, etc.) one more time than `NioServerSocketChannel.doClose`, but the core is still `javaChannel().close()`. `closeFuture.setClosed()` notifies all listeners waiting on `closeFuture` (e.g., user's `f.channel().closeFuture().sync()` returns).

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
**Semantics**: identical to server. `canceled` uses `AtomicBoolean` for idempotency. `key.cancel()` marks the key invalid; the selector removes it from keys on next select. `cancelledKeys++` accumulates; when exceeding `CLEANUP_INTERVAL` (256), sets `needsToSelectAgain = true` — detected by Phase 6 step 6's `processSelectedKeysOptimized`, triggering a re-select to clean the selector's internal cache.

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
| JDK `SocketChannel` | closed, FD released |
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
- **Difference from server**: none.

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

**Trigger**: user code `group.shutdownGracefully()`.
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
**Semantics**: identical to server. `state` is modified via CAS because multiple threads may call shutdown concurrently. `wakeup = true` means the selector needs to be woken — the EL thread may be blocked in `selector.select(timeout)` and must be woken to detect the state change.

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
**Semantics**: closing the selector is the final step, ensuring all SelectionKeys are invalidated and FDs released.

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

**Note**: the `terminationFuture` returned by `shutdownGracefully()` completes; user code continues. After the group is shut down, the Bootstrap lifecycle is fully finished.

### Phase end state

| Field / resource | State |
|---|---|
| all EL threads | exited |
| all JDK `Selectors` | closed |
| `state` | `ST_TERMINATED` |
| `terminationFuture` | complete |
| Bootstrap | lifecycle fully finished |

---

## Appendix: Key design points summary

1. **EventLoop binding is permanent** — once a channel is bound to an EL, all subsequent operations run on that EL thread, no synchronization needed (Phase 4 step 1).
2. **IoHandle abstraction decouples** — 4.2 introduces `IoHandle`/`IoRegistration`/`IoHandler` three layers, so the channel doesn't directly touch the JDK selector, supporting NIO/Epoll/IoUring (Phase 4 steps 4-9).
3. **Two-step registration** — `interestOps=0` registration, then submit read ops on `channelActive`, avoiding events when pipeline isn't ready (Phase 4 step 7 + Phase 5 steps 7-9).
4. **Non-blocking connect in two steps** — `doConnect` returns immediately not connected → submit `OP_CONNECT`; selector reports ready → `finishConnect` confirms; with timeout timer and cancel listener (Phase 5 steps 2-5c).
5. **selectedKeys array optimization** — reflectively replaces JDK SelectorImpl's `selectedKeys` field, avoiding iterator allocation (Phase 0-1 step 6).
6. **Lazy EL thread start** — thread starts only on `execute`, saving resources (Phase 4 step 1).
7. **Attachment decoupling** — `processSelectedKey` gets `DefaultNioRegistration` via `k.attachment()`, not holding the channel directly, decoupling IO strategy (Phase 6 step 7).
8. **wakeup optimization** — `wakenUp` AtomicBoolean reduces `selector.wakeup()` calls (an expensive syscall) (Phase 6 step 4).
9. **Graceful shutdown** — `confirmShutdown` quiet period + hard timeout, ensuring no tasks are lost (Phase 9 step 3).
10. **Client and server share Phase 4/6/7/8/9** — register, read, write, close, shutdown are nearly identical between client and server; differences are only in Phase 5 (connect vs bind) and channel type (`NioSocketChannel` vs `NioServerSocketChannel`).
