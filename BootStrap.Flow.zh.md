# Netty 客户端完整流程 — 按 PUML 时序逐条解析

> **版本**:Netty 4.2.15.Final
> **源码来源**:本地解压的 `netty-transport-4.2.15.Final-sources.jar` 与 `netty-common-4.2.15.Final-sources.jar`
> **配套时序图**:[`BootStrap.Flow.puml`](./BootStrap.Flow.puml)(本文档严格按其 9 个 Phase 顺序解析)
> **英文版**:[`BootStrap.Flow.md`](./BootStrap.Flow.md)
> **服务端对照**:[`ServerBootStrap.Flow.zh.md`](./ServerBootStrap.Flow.zh.md)

---

## 0. 文档约定

### 0.1 启动代码

假设客户端启动代码如下,后续解析均以此代码为线索:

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

### 0.2 每条时序消息的描述格式

每条消息统一按以下五段描述,无内容的段标注"无":

- **执行**:对应的类与方法路径,以及实际执行到的代码块
- **触发**:由谁、因何调用本方法
- **返回**:本方法的返回值或回调时机
- **副作用**:执行后字段、状态、JDK 资源的变化
- **语义**:为什么这样设计,前置条件、参数来源、与其他步骤的关联

### 0.3 源码块标注规范

```java
// 文件路径(相对 netty 源码 jar 解压目录)
方法签名 {
    代码行;                                         // ★ 关键动作,或 → Phase X.Y 跳转
}
```

- `★` 标注关键动作(JDK 调用、字段赋值、事件触发等)
- `→ Phase X.Y` 标注跨 Phase 的跳转点
- 省略的代码用 `...` 表示,并附简要说明

### 0.4 术语表

| 术语 | 含义 |
|---|---|
| EventLoop 线程 | `SingleThreadIoEventLoop` 持有的工作线程,负责 IO 与任务执行 |
| 用户线程 | 调用 `bootstrap.connect(...)` 的主线程 |
| EL 线程 | EventLoop 线程的简称 |
| 注册 | 把 JDK `SelectableChannel` 关联到 JDK `Selector` 的动作 |
| 激活 | channel 进入 `isActive() == true` 状态 |
| 提交 ops | 调用 `key.interestOps(...)` 修改 selector 监听的事件类型 |
| 非阻塞连接 | `SocketChannel.connect` 在非阻塞模式下立即返回,可能未真正连上,需后续 `finishConnect` 确认 |

### 0.5 客户端与服务端的关键差异

| 维度 | 服务端 (`ServerBootstrap`) | 客户端 (`Bootstrap`) |
|---|---|---|
| EventLoopGroup | `boss` + `worker` 两个 group | 单个 `group` |
| Channel 类型 | `NioServerSocketChannel` | `NioSocketChannel` |
| `readInterestOp` | `OP_ACCEPT` | `OP_READ`(由 `AbstractNioByteChannel` 硬编码) |
| 入口操作 | `bind(port)` | `connect(host, port)` |
| 用户 handler 配置 | `childHandler`(用于子 channel) | `handler`(用于本 channel) |
| 激活条件 | bind 成功 | connect 成功(`isActive()` = `isOpen() && isConnected()`) |
| 主 IO 动作 | accept 新连接 | 直接读写数据 |
| Phase 5 复杂度 | 简单(bind 立即成功 → channelActive) | 复杂(非阻塞 connect 可能需 OP_CONNECT + finishConnect 两步) |

---

## Phase 0-1:Bootstrap 与 EventLoopGroup 构造

### Phase 概览

- **起点**:用户代码进入 `new Bootstrap()` 与 `new MultiThreadIoEventLoopGroup(...)`。
- **终点**:`group`(单个 `MultiThreadIoEventLoopGroup`)构造完成,持有 `CPU*2` 个 `SingleThreadIoEventLoop`,每个 loop 持有独立的 `NioIoHandler` 与 JDK `Selector`。
- **关键动作**:打开 JDK `Selector`,并用反射把其内部 `selectedKeys` 字段替换为 Netty 的 `SelectedSelectionKeySet`。
- **未启动**:EventLoop 工作线程尚未启动,要等到 Phase 4 的 `eventLoop.execute(...)` 才会懒启动。
- **与服务端差异**:服务端构造两个 group(boss + worker);客户端只构造一个,既负责 connect 又负责后续读写。

### 时序解析

#### 1. `U -> B: new Bootstrap()`

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
public Bootstrap() { }
```

**触发**:用户代码 `new Bootstrap()`。
**返回**:空的 `Bootstrap` 实例。
**副作用**:所有字段(`group`、`resolver`、`remoteAddress`、`handler`)均为默认值(null)。
**语义**:`Bootstrap` 是客户端配置收集器,本身不持有网络资源,空构造即可。后续 `.group()`、`.channel()`、`.handler()` 等链式调用逐步填充字段。与服务端 `ServerBootstrap` 相比,客户端不需要 `childGroup`/`childHandler`(因为没有"accepted child channel"概念)。

#### 2. `U -> BG: new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory())`

**执行**:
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

**触发**:用户代码 `new MultiThreadIoEventLoopGroup(...)`。
**返回**:`MultiThreadIoEventLoopGroup` 实例,内部已构造好若干 child EventLoop。
**副作用**:暂无,实际构造在父类 `MultithreadEventExecutorGroup` 中完成(见下条)。
**语义**:与服务端完全相同 —— `NioIoHandler.newFactory()` 返回 `IoHandlerFactory`,后续每个 EventLoop 创建时都会调它的 `newHandler(executor)` 生成一个属于自己的 `NioIoHandler`。客户端只创建一个 group,后续所有 IO(包括 connect 与读写)都在这个 group 上完成。

#### 3. `loop: BG -> EL: new SingleThreadIoEventLoop(this, executor, ioHandlerFactory)` × nThreads

**执行**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java
protected MultithreadEventExecutorGroup(int nThreads, Executor executor,
                                        EventExecutorChooserFactory chooserFactory, Object... args) {
    checkPositive(nThreads, "nThreads");

    if (executor == null) {
        executor = new ThreadPerTaskExecutor(newDefaultThreadFactory());   // ★ 每个任务新起一个线程
    }

    children = new EventExecutor[nThreads];

    for (int i = 0; i < nThreads; i ++) {
        boolean success = false;
        try {
            children[i] = newChild(executor, args);                        // ★ 创建 SingleThreadIoEventLoop
            success = true;
        } catch (Exception e) {
            throw new IllegalStateException("failed to create a child event loop", e);
        } finally {
            if (!success) {
                // 失败回滚:关闭已创建的 child 并等待终止
                for (int j = 0; j < i; j ++) {
                    children[j].shutdownGracefully();
                }
                ...
            }
        }
    }
    chooser = chooserFactory.newChooser(children);                         // ★ round-robin chooser

    final FutureListener<Object> terminationListener = future -> {
        if (terminatedChildren.incrementAndGet() == children.length) {
            terminationFuture.setSuccess(null);                            // 所有 child 终止后才完成 group 的 terminationFuture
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

**触发**:`MultithreadEventExecutorGroup` 构造函数中的循环 `for (int i = 0; i < nThreads; i ++)`。
**返回**:每个循环返回一个 `SingleThreadIoEventLoop`,存入 `children[i]`。
**副作用**:
- `children` 数组填满 `nThreads` 个 EventLoop
- `chooser` 设为 `DefaultEventExecutorChooserFactory.newChooser(children)`
- 给每个 child 注册 `terminationListener`
**语义**:`nThreads` 默认为 `CPU * 2`。`ThreadPerTaskExecutor` 用 `DefaultThreadFactory` 创建线程,但**此刻线程并未启动** —— 真正的线程启动发生在 Phase 4 的 `eventLoop.execute(...)`。

#### 4. `EL -> NH: ioHandlerFactory.newHandler(this) — new NioIoHandler`

**执行**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
public SingleThreadIoEventLoop(IoEventLoopGroup parent, Executor executor, IoHandlerFactory ioHandlerFactory) {
    super(parent, executor, false,
            ObjectUtil.checkNotNull(ioHandlerFactory, "ioHandlerFactory").isChangingThreadSupported());
    this.maxTaskProcessingQuantumNs = DEFAULT_MAX_TASK_PROCESSING_QUANTUM_NS;
    this.ioHandler = ioHandlerFactory.newHandler(this);                   // ★ new NioIoHandler
}
```

**触发**:`new SingleThreadIoEventLoop(...)` 构造过程中。
**返回**:一个 `NioIoHandler` 实例,存到 `this.ioHandler` 字段。
**副作用**:`SingleThreadIoEventLoop.ioHandler` 字段赋值,后续 `register(...)`、`runIo()` 都通过它走。
**语义**:每个 EventLoop 拥有独立的 `NioIoHandler`,即拥有独立的 JDK `Selector`。这让每个 EL 线程只在自己 selector 上 select,避免跨线程同步。

#### 5. `EL -> NH: new NioIoHandler(executor, provider, strategy)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
private NioIoHandler(ThreadAwareExecutor executor, SelectorProvider selectorProvider,
                     SelectStrategy strategy) {
    this.executor = ObjectUtil.checkNotNull(executor, "executionContext");
    this.provider = ObjectUtil.checkNotNull(selectorProvider, "selectorProvider");
    this.selectStrategy = ObjectUtil.checkNotNull(strategy, "selectStrategy");
    final SelectorTuple selectorTuple = openSelector();                   // ★ → 步骤 6
    this.selector = selectorTuple.selector;
    this.unwrappedSelector = selectorTuple.unwrappedSelector;
}
```

**触发**:`ioHandlerFactory.newHandler(this)` 内部 `new NioIoHandler(...)`。
**返回**:`NioIoHandler` 实例,持有 `executor`、`provider`、`selectStrategy`、`selector`、`unwrappedSelector`。
**副作用**:`executor` 字段指向 EventLoop 自身(它实现了 `ThreadAwareExecutor`);`selector` 与 `unwrappedSelector` 字段在下一步 `openSelector()` 中赋值。
**语义**:与服务端完全相同。

#### 6. `EL -> NH: openSelector() — reflectively replace selectedKeys with SelectedSelectionKeySet`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — openSelector()
private SelectorTuple openSelector() {
    final Selector unwrappedSelector;
    try {
        unwrappedSelector = provider.openSelector();                      // ★ JDK Selector.open()
    } catch (IOException e) {
        throw new ChannelException("failed to open a new selector", e);
    }

    if (DISABLE_KEY_SET_OPTIMIZATION) {
        return new SelectorTuple(unwrappedSelector);
    }

    // 用反射定位 sun.nio.ch.SelectorImpl 类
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
    final SelectedSelectionKeySet selectedKeySet = new SelectedSelectionKeySet();   // ★ Netty 的数组实现

    // 反射或 Unsafe 替换 SelectorImpl 的 selectedKeys / publicSelectedKeys 字段
    Object maybeException = AccessController.doPrivileged(new PrivilegedAction<Object>() {
        @Override
        public Object run() {
            try {
                Field selectedKeysField = selectorImplClass.getDeclaredField("selectedKeys");
                Field publicSelectedKeysField = selectorImplClass.getDeclaredField("publicSelectedKeys");

                if (PlatformDependent.javaVersion() >= 9 && PlatformDependent.hasUnsafe()) {
                    // 优先用 Unsafe 替换,JDK 9+ 无需 --add-opens
                    long selectedKeysFieldOffset = PlatformDependent.objectFieldOffset(selectedKeysField);
                    long publicSelectedKeysFieldOffset = PlatformDependent.objectFieldOffset(publicSelectedKeysField);
                    if (selectedKeysFieldOffset != -1 && publicSelectedKeysFieldOffset != -1) {
                        PlatformDependent.putObject(unwrappedSelector, selectedKeysFieldOffset, selectedKeySet);
                        PlatformDependent.putObject(unwrappedSelector, publicSelectedKeysFieldOffset, selectedKeySet);
                        return null;
                    }
                }
                // 回退到反射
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
    selectedKeys = selectedKeySet;                                         // ★ 存到 NioIoHandler 字段
    return new SelectorTuple(unwrappedSelector,
            new SelectedSelectionKeySetSelector(unwrappedSelector, selectedKeySet));
}
```

**触发**:`NioIoHandler` 构造器调用 `openSelector()`。
**返回**:`SelectorTuple` 包含 `unwrappedSelector`(原始 JDK Selector)和包装后的 `selector`(`SelectedSelectionKeySetSelector`,把 `select()` 返回的 Set 转发到 `SelectedSelectionKeySet`)。
**副作用**:
- JDK `Selector` 实例已打开
- `sun.nio.ch.SelectorImpl` 的 `selectedKeys` 与 `publicSelectedKeys` 字段被替换为 `SelectedSelectionKeySet`(基于数组的实现,避免迭代器分配)
- `NioIoHandler.selectedKeys` 字段指向同一个 `SelectedSelectionKeySet`,Phase 6 中 `processSelectedKeysOptimized()` 直接遍历这个数组
**语义**:JDK `Selector.selectedKeys()` 默认返回 `HashSet`,每次迭代产生 iterator 对象,在 IO 密集场景产生大量垃圾。Netty 用数组替换它,`SelectionKey` 直接 `add` 到数组末尾,遍历时按下标访问,完后 `reset()` 重置 size —— 零迭代器分配。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `group` | 持有 `CPU*2` 个 `SingleThreadIoEventLoop` |
| 每个 `SingleThreadIoEventLoop.ioHandler` | 一个 `NioIoHandler` 实例 |
| 每个 `NioIoHandler.unwrappedSelector` | 一个 JDK `Selector`,已打开 |
| 每个 `NioIoHandler.selectedKeys` | 一个 `SelectedSelectionKeySet` 数组,已替换到 JDK Selector 内部 |
| EventLoop 工作线程 | **未启动**;要等 Phase 4 的 `eventLoop.execute(...)` 触发 |
| `chooser` | round-robin |

---

## Phase 2-3:配置与创建 channel

### Phase 概览

- **起点**:用户代码 `.group(group)`。
- **终点**:`NioSocketChannel` 已创建并初始化(装入了用户的 `handler`),已交给 group 准备注册。
- **关键动作**:
  1. 配置 Bootstrap 的 group、channelFactory、handler 等字段。
  2. `connect(host, port)` 触发 `doResolveAndConnect` → `initAndRegister`。
  3. 反射创建 `NioSocketChannel`,内部打开 JDK `SocketChannel`,设非阻塞,`readInterestOp = OP_READ`(由 `AbstractNioByteChannel` 硬编码)。
  4. `Bootstrap.init` 装 `config.handler()`(直接装,不需要像服务端那样用 `ChannelInitializer` 延迟到注册后)。
- **与服务端差异**:服务端 `init` 必须用 `ChannelInitializer` 延迟装 `ServerBootstrapAcceptor`,客户端可以直接装 `config.handler()`(因为没有 acceptor 这种 server 专属 handler)。但用户也常用 `ChannelInitializer` 来装多个 handler,这与服务端一致。

### 时序解析

#### 1. `U -> B: .group(group).channel(NioSocketChannel.class).handler(...)`

**执行**(链式调用):

```java
// io/netty/bootstrap/AbstractBootstrap.java
public B group(EventLoopGroup group) {
    ObjectUtil.checkNotNull(group, "group");
    if (this.group != null) {
        throw new IllegalStateException("group set already");
    }
    this.group = group;                                                   // ★ Bootstrap.group = group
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
    this.channelFactory = channelFactory;                                 // ★ 存下 ReflectiveChannelFactory
    return self();
}

// io/netty/channel/ReflectiveChannelFactory.java
public ReflectiveChannelFactory(Class<? extends T> clazz) {
    ObjectUtil.checkNotNull(clazz, "clazz");
    try {
        this.constructor = clazz.getConstructor();                        // ★ 拿到 NioSocketChannel 无参构造器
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

**触发**:用户链式调用。
**返回**:`this`(支持链式)。
**副作用**:
- `AbstractBootstrap.group = group`
- `AbstractBootstrap.channelFactory = ReflectiveChannelFactory(NioSocketChannel.class)`
- `AbstractBootstrap.handler = 用户的 handler`(可能是 `ChannelInitializer` 或单个 handler)
**语义**:`channel(Class)` 不直接存 class,而是包成 `ReflectiveChannelFactory` —— 让 `AbstractBootstrap` 不依赖具体 channel 类。`group` 设过一次后不能改,抛 `IllegalStateException` 防止用户误用。**与服务端差异**:服务端用 `childHandler` 配置子 channel 的 handler,客户端用 `handler` 配置本 channel 的 handler(因为只有一个 channel)。

#### 2. `U -> B: connect(remoteAddress)` → `B -> AB: validate()`

**执行**:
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

**触发**:用户代码 `b.connect("127.0.0.1", 8080)`。
**返回**:`ChannelFuture`,connect 完成时设成功。
**副作用**:无;仅校验。
**语义**:`validate()` 是 fail-fast,确保关键字段已配置。客户端校验 `handler`(而不是 `childHandler`),如果没设抛异常。

#### 3. `B -> B: doResolveAndConnect(remoteAddress, localAddress)`

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
private ChannelFuture doResolveAndConnect(final SocketAddress remoteAddress, final SocketAddress localAddress) {
    final ChannelFuture regFuture = initAndRegister();                   // ★ → Phase 2-3 步骤 4 + Phase 4
    final Channel channel = regFuture.channel();

    if (regFuture.isDone()) {
        if (!regFuture.isSuccess()) {
            return regFuture;                                             // 注册失败,直接返回失败 future
        }
        return doResolveAndConnect0(channel, remoteAddress, localAddress, channel.newPromise());   // ★ → 步骤 3b
    } else {
        // 异步注册 —— 挂 listener 等 register 完成后再 connect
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

**触发**:`connect(...)` 内部。
**返回**:connect 的 `ChannelFuture`。
**副作用**:无;编排注册与连接的顺序。
**语义**:与服务端 `doBind` 类似,只是把 `doBind0` 换成了 `doResolveAndConnect0`。NIO 的注册通常很快,`regFuture.isDone()` 多数情况为 true,走同步分支。异步分支用 `PendingRegistrationPromise`,在 listener 触发前先调 `registered()`,确保后续 `connect` 在已注册的 channel 上执行。

#### 3b. `doResolveAndConnect0` 内部:解析 + 调 doConnect

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
private ChannelFuture doResolveAndConnect0(final Channel channel, SocketAddress remoteAddress,
                                           final SocketAddress localAddress, final ChannelPromise promise) {
    try {
        if (disableResolver) {
            doConnect(remoteAddress, localAddress, promise);             // ★ → 步骤 3c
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
            // 地址已解析(如直接传 InetSocketAddress)或 resolver 不支持,直接 connect
            doConnect(remoteAddress, localAddress, promise);             // ★ → 步骤 3c
            return promise;
        }

        final Future<SocketAddress> resolveFuture = resolver.resolve(remoteAddress);

        if (resolveFuture.isDone()) {
            final Throwable resolveFailureCause = resolveFuture.cause();
            if (resolveFailureCause != null) {
                channel.close();
                promise.setFailure(resolveFailureCause);
            } else {
                doConnect(resolveFuture.getNow(), localAddress, promise); // 解析成功后 connect
            }
            return promise;
        }

        // 异步解析 —— 挂 listener 等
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

**触发**:`doResolveAndConnect` 中。
**返回**:无;通过 promise 异步通知。
**副作用**:可能触发地址解析,完成后调 `doConnect`。
**语义**:`doResolveAndConnect0` 多了一步"地址解析"(`AddressResolver`),支持把 `InetSocketAddress.createUnresolved` 这种未解析的地址解析成具体 IP。如果用户直接传已解析的 `InetSocketAddress`(如 `new InetSocketAddress("127.0.0.1", 8080)`),`resolver.isResolved` 返回 true,直接走 `doConnect`,不做 DNS 查询。本例用户传的是字符串 `"127.0.0.1"`,Bootstrap 先包装成 `InetSocketAddress.createUnresolved("127.0.0.1", 8080)`,然后 resolver 解析(对 IP 字符串是同步立即完成的)。

#### 3c. `doConnect(remoteAddress, localAddress, connectPromise)`

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
private static void doConnect(
        final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise connectPromise) {

    // This method is invoked before channelRegistered() is triggered.  Give user handlers a chance to set up
    // the pipeline in its channelRegistered() implementation.
    final Channel channel = connectPromise.channel();
    channel.eventLoop().execute(new Runnable() {                          // ★ 把 connect 任务串到 EL 线程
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

**触发**:`doResolveAndConnect0` 中。
**返回**:无;通过 promise 异步通知。
**副作用**:把 `channel.connect` 任务提交到 EL 线程。
**语义**:与服务端 `doBind0` 类似,只是把 `channel.bind` 换成 `channel.connect`。`channel.eventLoop()` 返回 Phase 4 绑定的 EL。`execute` 把 connect 任务串到 EL 线程,确保 `doConnect` 在 EL 线程执行。`CLOSE_ON_FAILURE` listener:connect 失败则自动关闭 channel。`channel.connect(...)` 沿 pipeline 出站传播,最终调到 `unsafe.connect`。

#### 4. `B -> AB: initAndRegister()` (inherited from AbstractBootstrap)

**执行**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
final ChannelFuture initAndRegister() {
    Channel channel = null;
    try {
        channel = channelFactory.newChannel();                           // ★ → 步骤 5
        init(channel);                                                    // ★ → 步骤 8
    } catch (Throwable t) {
        if (channel != null) {
            channel.unsafe().closeForcibly();                            // 创建成功但 init 失败,强制关闭
            return new DefaultChannelPromise(channel, GlobalEventExecutor.INSTANCE).setFailure(t);
        }
        return new DefaultChannelPromise(new FailedChannel(), GlobalEventExecutor.INSTANCE).setFailure(t);
    }

    final ChannelFuture regFuture = config().group().register(channel);   // ★ → Phase 4 步骤 1
    if (regFuture.cause() != null) {
        if (channel.isRegistered()) channel.close();
        else                        channel.unsafe().closeForcibly();
    }
    return regFuture;
}
```

**触发**:`doResolveAndConnect` 内部。
**返回**:注册的 `ChannelFuture`。
**副作用**:三步执行(创建、init、register)。
**语义**:与服务端完全相同 —— bootstrap 流程的核心调度点。三个步骤分开:创建(init)在用户线程,register 把 channel 交给 EL。

#### 5. `AB -> SC: channelFactory.newChannel()` (反射 new NioSocketChannel)

**执行**:
```java
// io/netty/channel/ReflectiveChannelFactory.java
@Override
public T newChannel() {
    try {
        return constructor.newInstance();                                 // ★ 反射调 NioSocketChannel()
    } catch (Throwable t) {
        throw new ChannelException("Unable to create Channel from class " + constructor.getDeclaringClass(), t);
    }
}
```

**触发**:`initAndRegister` 中 `channelFactory.newChannel()`。
**返回**:`NioSocketChannel` 实例。
**副作用**:无字段变化;只是创建对象。
**语义**:用反射而不是 `new NioSocketChannel()`,让 `AbstractBootstrap` 不依赖具体 channel 类。

#### 6. `SC -> SC: newChannel() -> JDK SocketChannel; configureBlocking(false)`

**执行**:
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
        SocketChannel channel =
                SelectorProviderUtil.newChannel(OPEN_SOCKET_CHANNEL_WITH_FAMILY, provider, family);
        return channel == null ? provider.openSocketChannel() : channel;   // ★ JDK SocketChannel.open()
    } catch (IOException e) {
        throw new ChannelException("Failed to open a socket.", e);
    }
}
```

**触发**:`newChannel()` 反射调用 `NioSocketChannel()`。
**返回**:JDK `SocketChannel` 实例(尚未 connect)。
**副作用**:打开了一个 JDK 文件描述符。
**语义**:与服务端的 `NioServerSocketChannel.newChannel` 类似,只是打开的是 `SocketChannel` 而不是 `ServerSocketChannel`。

#### 7. `SC -> AN: super(parent, socket) — AbstractNioByteChannel -> AbstractNioChannel — store ch, readInterestOp=OP_READ`

**执行**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
public NioSocketChannel(Channel parent, SocketChannel socket) {
    super(parent, socket);                                                // ★ AbstractNioByteChannel
    config = new NioSocketChannelConfig(this, socket.socket());
}

// io/netty/channel/nio/AbstractNioByteChannel.java
protected AbstractNioByteChannel(Channel parent, SelectableChannel ch) {
    super(parent, ch, SelectionKey.OP_READ);                             // ★ 硬编码 OP_READ
}

// io/netty/channel/nio/AbstractNioChannel.java
protected AbstractNioChannel(Channel parent, SelectableChannel ch, int readOps) {
    this(parent, ch, NioIoOps.valueOf(readOps));                          // OP_READ(1) -> NioIoOps.READ
}

protected AbstractNioChannel(Channel parent, SelectableChannel ch, NioIoOps readOps) {
    super(parent);                                                        // ★ AbstractChannel 构造,建 pipeline
    this.ch = ch;                                                        // ★ 存下 JDK SocketChannel
    this.readInterestOp = ObjectUtil.checkNotNull(readOps, "readOps").value;   // ★ 存 1 (OP_READ)
    this.readOps = readOps;                                              // ★ 存 NioIoOps.READ
    try {
        ch.configureBlocking(false);                                     // ★ 必须非阻塞才能用 selector
    } catch (IOException e) {
        try { ch.close(); } catch (IOException e2) { ... }
        throw new ChannelException("Failed to enter non-blocking mode.", e);
    }
}
```

**触发**:`NioSocketChannel(Channel parent, SocketChannel socket)` 构造器调用 `super(parent, socket)`。
**返回**:无(构造器)。
**副作用**:
- `AbstractNioChannel.ch = JDK SocketChannel`(后续 `javaChannel()` 返回它)
- `AbstractNioChannel.readInterestOp = 1`(OP_READ 的 int 值)
- `AbstractNioChannel.readOps = NioIoOps.READ`
- JDK channel 已设为非阻塞模式
- `AbstractChannel` 父类构造器已创建 `ChannelPipeline`(`pipeline` 字段)
**语义**:**关键差异点** —— 服务端 `NioServerSocketChannel` 直接传 `SelectionKey.OP_ACCEPT`,客户端 `NioSocketChannel` 通过 `AbstractNioByteChannel` 间接传 `SelectionKey.OP_READ`。`AbstractNioByteChannel` 是"读字节"型 channel 的抽象(对应 server 的"读消息"型 `AbstractNioMessageChannel`),硬编码 `OP_READ` 是因为字节型 channel 永远监听读。`configureBlocking(false)` 必须在注册到 selector 之前调,否则 JDK 会抛 `IllegalBlockingModeException`。

#### 8. `B -> B: init(channel)` → `B -> PL: addLast(config.handler())`

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
@Override
void init(Channel channel) throws Throwable {
    ChannelPipeline p = channel.pipeline();
    p.addLast(config.handler());                                          // ★ 直接装用户的 handler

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

**触发**:`initAndRegister` 中 `init(channel)`。
**返回**:无。
**副作用**:
- pipeline 中添加了 `config.handler()` —— 通常是用户的 `ChannelInitializer`
- `option` 与 `attr` 应用到 channel
**语义**:**与服务端差异**:服务端 `init` 用 `ChannelInitializer` 包装,在 `initChannel` 里既装 server-channel 级 handler 又排队装 `ServerBootstrapAcceptor`;客户端 `init` 直接 `addLast(config.handler())`,因为没有 acceptor。如果用户的 `handler` 本身是 `ChannelInitializer`,它的 `initChannel` 仍然要等 channel 注册后(Phase 4 步骤 12 的 `invokeHandlerAddedIfNeeded`)才跑。

#### 9. `AB -> BG: group().register(channel)` → `BG -> EL: chooser.next().register(channel)`

**执行**:
```java
// 在 initAndRegister 末尾
final ChannelFuture regFuture = config().group().register(channel);

// config().group() 返回 Bootstrap.group
// group.register(channel) 链路:
//   MultiThreadIoEventLoopGroup 没有重写 register(Channel),继承自 MultithreadEventLoopGroup:
//     public ChannelFuture register(Channel channel) {
//         return next().register(channel);    // next() 用 chooser 选一个 EL
//     }
//   next() 返回 SingleThreadIoEventLoop,调它的 register(channel)

// io/netty/channel/SingleThreadEventLoop.java
@Override
public ChannelFuture register(Channel channel) {
    return register(new DefaultChannelPromise(channel, this));
}

@Override
public ChannelFuture register(final ChannelPromise promise) {
    ObjectUtil.checkNotNull(promise, "promise");
    promise.channel().unsafe().register(this, promise);                   // ★ → Phase 4 步骤 1
    return promise;
}
```

**触发**:`initAndRegister` 末尾。
**返回**:`ChannelFuture`,注册完成时设成功。
**副作用**:无字段变化;只是把 channel 交给 EventLoop。
**语义**:`chooser.next()` 用 round-robin 选 EL。`unsafe().register(this, promise)` 是关键调用,把 channel 绑到 EventLoop 上 —— 进入 Phase 4。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `NioSocketChannel.ch` | JDK `SocketChannel`(已打开、非阻塞、未 connect) |
| `AbstractNioChannel.readInterestOp` | `SelectionKey.OP_READ` (1),已存字段,未使用 |
| `AbstractNioChannel.readOps` | `NioIoOps.READ`,已存字段,未使用 |
| `AbstractNioChannel.registration` | null(尚未注册) |
| `channel.pipeline()` | 含用户的 `handler`(可能是 `ChannelInitializer`) |
| `channel.eventLoop` | null(尚未绑定) |

---

## Phase 4:注册到 EventLoop 与 Selector

### Phase 概览

- **起点**:`AbstractUnsafe.register(this, promise)` 被调用,channel 即将绑定到 EventLoop。
- **终点**:JDK `SelectionKey` 已创建并落到 EL selector 上,`interestOps=0`;pipeline 触发 `channelRegistered`,但 `channelActive` 未触发(因 channel 还未 connect)。
- **关键动作**:
  1. channel 绑定到 EventLoop,串到 EL 线程执行(若当前不是 EL 线程)。
  2. `register0` 调 `doRegister` 把 `AbstractNioUnsafe`(充当 `IoHandle`)交给 `IoEventLoop.register`。
  3. `NioIoHandler.register` 创建 `DefaultNioRegistration`,真正调 JDK `SelectableChannel.register(selector, 0, this)`。
  4. 注册完成后,`register0` 的 listener 触发 `invokeHandlerAddedIfNeeded`(跑用户的 `ChannelInitializer.initChannel`,如果用了)与 `fireChannelRegistered`。
- **线程切换点**:步骤 1-2 可能在用户线程执行,步骤 3 起在 EL 线程执行。
- **与服务端差异**:无差异,完全相同。

### 时序解析

#### 1. `EL -> AU: unsafe().register(this, promise)`

**执行**:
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

    AbstractChannel.this.eventLoop = eventLoop;                           // ★ channel 永久绑定到这个 EL 线程

    // 清掉 pipeline 中 context 缓存的 executor(防止之前注册残留)
    AbstractChannelHandlerContext context = pipeline.tail;
    do {
        context.contextExecutor = null;
        context = context.prev;
    } while (context != null);

    if (eventLoop.inEventLoop()) {
        register0(promise);
    } else {
        try {
            eventLoop.execute(new Runnable() {
                @Override
                public void run() {
                    register0(promise);                                   // ★ 串到 EL 线程,→ 步骤 3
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

**触发**:`SingleThreadEventLoop.register(channel)` 内部 `promise.channel().unsafe().register(this, promise)`。
**返回**:无;通过 promise 异步通知。
**副作用**:
- `AbstractChannel.eventLoop = eventLoop`(永久绑定)
- 清掉 pipeline 中所有 `ChannelHandlerContext.contextExecutor`
**语义**:与服务端完全相同。**EventLoop 绑定是永久的** —— channel 一旦绑定到某个 EL,后续所有操作都在该 EL 线程上执行,无需同步。**线程切换点** —— 如果当前线程不是 EL 线程(常见,用户线程调 `connect`),走 `else` 分支,`eventLoop.execute(...)` 同时是 **EventLoop 线程的懒启动触发点**。

#### 2. `AU -> AU: assign eventLoop field; if inEventLoop: register0; else: execute(register0)`

**说明**:见步骤 1 的代码与说明。**这是从用户线程切换到 EL 线程的关键点**。

#### 3. `AU -> AU: register0(promise)`

**执行**:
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

            pipeline.invokeHandlerAddedIfNeeded();                       // ★ → 步骤 12

            safeSetSuccess(promise);
            pipeline.fireChannelRegistered();                            // ★ 触发 channelRegistered

            if (isActive()) {                                            // 此时未 connect,isActive()=false
                if (firstRegistration) {
                    pipeline.fireChannelActive();                       // ★ 跳过(条件不满足)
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
    doRegister(registerPromise);                                         // ★ → 步骤 4
}
```

**触发**:步骤 1 中 `register0(promise)` 直接调用(EL 线程内)或 `execute(() -> register0(promise))` 排队后执行。
**返回**:无;通过 `registerPromise` 的 listener 异步通知。
**副作用**:
- 创建 `registerPromise` 作为 `doRegister` 的回调载体
- `firstRegistration = neverRegistered`(此时为 true)
- 挂 listener:doRegister 成功后跑 `invokeHandlerAddedIfNeeded`、`fireChannelRegistered`,可能跑 `fireChannelActive`
**语义**:与服务端完全相同。`register0` 把"注册"和"事件触发"分开。**顺序很重要**:先 `invokeHandlerAddedIfNeeded`(让 `ChannelInitializer.initChannel` 跑,装业务 handler),再 `safeSetSuccess(promise)`(此时用户的 listener 触发,handler 必须已就位),最后 `fireChannelRegistered`。`isActive()` 此时为 false(未 connect),跳过 `fireChannelActive`。Phase 5 的 `connect` 成功后会再触发 `channelActive`。

#### 4. `AU -> AN: doRegister(registerPromise)`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
@SuppressWarnings("unchecked")
@Override
protected void doRegister(ChannelPromise promise) {
    assert registration == null;
    ((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())    // ★ unsafe 充当 IoHandle,→ 步骤 5
        .addListener(f -> {
            if (f.isSuccess()) {
                registration = (IoRegistration) f.getNow();              // ★ 存注册句柄
                promise.setSuccess();                                    // ★ 触发 register0 的 listener
            } else {
                promise.setFailure(f.cause());
            }
        });
}
```

**触发**:`register0` 中 `doRegister(registerPromise)`。
**返回**:无;通过 `promise.setSuccess()` 触发 `register0` 的 listener。
**副作用**:把 `AbstractNioUnsafe` 作为 `IoHandle` 传给 `IoEventLoop.register`;挂 listener 成功后存 `registration` 字段。
**语义**:与服务端完全相同。**4.2 IoHandle 抽象的关键点**:`AbstractNioUnsafe` 同时实现 `NioUnsafe` 与 `NioIoHandle`,`selectableChannel()` 返回 channel 持有的 JDK `SelectableChannel`。这层抽象让同一个 `IoEventLoop` 实现可以挂不同的 IO 策略(NIO/Epoll/IoUring)。

#### 5. `AN -> EL: ((IoEventLoop) eventLoop).register((AbstractNioUnsafe) unsafe())`

**执行**(`AbstractNioUnsafe` 的 `selectableChannel` 实现):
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
        // 详见 Phase 5 步骤 5b 和 Phase 6 步骤 4
    }
    ...
}
```

**触发**:`doRegister` 中 `((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())`。
**返回**:`Future<IoRegistration>`,注册完成时设成功。
**副作用**:无;只是把 `AbstractNioUnsafe` 作为 `IoHandle` 传给 `IoEventLoop`。
**语义**:与服务端完全相同。

#### 6. `EL -> EL: registerForIo0(handle, promise)`

**执行**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
public final Future<IoRegistration> register(final IoHandle handle) {
    Promise<IoRegistration> promise = newPromise();
    if (inEventLoop()) {
        registerForIo0(handle, promise);                                 // ★ 已在 EL 线程,直接调
    } else {
        execute(() -> registerForIo0(handle, promise));
    }
    return promise;
}

private void registerForIo0(final IoHandle handle, Promise<IoRegistration> promise) {
    assert inEventLoop();
    final IoRegistration registration;
    try {
        registration = ioHandler.register(handle);                       // ★ → 步骤 7
    } catch (Exception e) {
        promise.setFailure(e);
        return;
    }
    numRegistrations.incrementAndGet();
    promise.setSuccess(new IoRegistrationWrapper(registration));         // ★ 触发 doRegister 的 listener
}
```

**触发**:`IoEventLoop.register(handle)` 内部。
**返回**:无;通过 `promise.setSuccess` 异步通知。
**副作用**:`numRegistrations` 自增(用于判断 EL 是否还有 channel,影响 `canSuspend`)。
**语义**:与服务端完全相同。

#### 7. `EL -> NH: ioHandler.register(handle)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public IoRegistration register(IoHandle handle) throws Exception {
    NioIoHandle nioHandle = nioHandle(handle);
    NioIoOps ops = NioIoOps.NONE;                                        // ★ 初始 interestOps = 0
    boolean selected = false;
    for (;;) {
        try {
            IoRegistration registration =
                    new DefaultNioRegistration(executor, nioHandle, ops, unwrappedSelector());   // ★ → 步骤 8-9
            handle.registered();
            return registration;
        } catch (CancelledKeyException e) {
            if (!selected) { selectNow(); selected = true; }
            else throw e;
        }
    }
}
```

**触发**:`registerForIo0` 中 `ioHandler.register(handle)`。
**返回**:`IoRegistration`(实际是 `DefaultNioRegistration`)。
**副作用**:
- 初始 `ops = NioIoOps.NONE`(0),不监听任何事件
- 若遇到 `CancelledKeyException`(JDK bug),`selectNow` 强制清理后重试一次
**语义**:与服务端完全相同。**为什么初始 `interestOps=0`**:channel 注册到 selector 时,pipeline 还没准备好(`invokeHandlerAddedIfNeeded` 还没跑),如果此时就监听 `OP_READ`,数据会来但 handler 未就位。所以 Netty 用两步:注册时不监听,等 Phase 5 的 `channelActive -> doBeginRead` 才提交 `OP_READ`。

#### 8. `NH -> NH: new DefaultNioRegistration(executor, handle, NONE, unwrappedSelector)`

**说明**:`DefaultNioRegistration` 构造器调用 `javaChannel().register(selector, 0, this)` —— 见步骤 9。

#### 9. `NH -> JDK: javaChannel().register(selector, 0, registration) — JDK SelectionKey created`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
final class DefaultNioRegistration implements IoRegistration {
    private final AtomicBoolean canceled = new AtomicBoolean();
    private final NioIoHandle handle;
    private volatile SelectionKey key;

    DefaultNioRegistration(ThreadAwareExecutor executor, NioIoHandle handle, NioIoOps initialOps, Selector selector)
            throws IOException {
        this.handle = handle;
        key = handle.selectableChannel().register(selector, initialOps.value, this);   // ★ JDK SelectionKey 落地
    }

    @Override
    public boolean isValid() {
        return !canceled.get() && key.isValid();
    }

    @Override
    public long submit(IoOps ops) {
        if (!isValid()) return -1;
        int v = cast(ops).value;
        key.interestOps(v);                                              // ★ 修改 interestOps
        return v;
    }

    @Override
    public boolean cancel() {
        if (!canceled.compareAndSet(false, true)) return false;
        key.cancel();                                                    // ★ JDK key.cancel()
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
        handle.handle(this, NioIoOps.eventOf(ready));                    // ★ → Phase 5 步骤 5b / Phase 6 步骤 4
    }
    ...
}
```

**触发**:`NioIoHandler.register` 中 `new DefaultNioRegistration(...)`。
**返回**:`DefaultNioRegistration` 实例。
**副作用**:**JDK `SelectionKey` 创建并落到 selector 上**。
- `key` 字段指向该 SelectionKey
- attachment 是 `this`(DefaultNioRegistration 自身)—— 后续 `processSelectedKey` 通过 `k.attachment()` 拿回它
**语义**:与服务端完全相同。这一行是整个注册流程的最终落点。三个参数:
- `selector`:这个 EL 线程独占的 JDK `Selector`
- `initialOps.value` = 0
- `this`(attachment):DefaultNioRegistration 自身

#### 10. `NH --> EL: IoRegistration` → `EL --> AN: Future<IoRegistration> success`

**执行**(回到 `registerForIo0`):
```java
registration = ioHandler.register(handle);                              // 步骤 7-9 已完成
numRegistrations.incrementAndGet();
promise.setSuccess(new IoRegistrationWrapper(registration));           // ★ 触发 doRegister 的 addListener
```

**触发**:`ioHandler.register` 返回后。
**返回**:无;`promise.setSuccess` 触发 `doRegister` 中的 `addListener`。
**副作用**:`numRegistrations++`,promise 设成功。
**语义**:把 `DefaultNioRegistration` 包成 `IoRegistrationWrapper` 作为 Future 的 result。

#### 11. `AN -> AN: registration = ...; registerPromise.setSuccess()`

**执行**(`doRegister` 的 listener 触发):
```java
.addListener(f -> {
    if (f.isSuccess()) {
        registration = (IoRegistration) f.getNow();                      // ★ 存到 AbstractNioChannel.registration 字段
        promise.setSuccess();                                            // ★ 触发 register0 的 listener(→ 步骤 12)
    } else {
        promise.setFailure(f.cause());
    }
});
```

**触发**:`registerForIo0` 中 `promise.setSuccess`。
**返回**:无;`promise.setSuccess` 触发 `register0` 的 listener。
**副作用**:`AbstractNioChannel.registration = IoRegistrationWrapper(DefaultNioRegistration)`。
**语义**:与服务端完全相同。

#### 12. `AU -> PL: invokeHandlerAddedIfNeeded() — triggers ChannelInitializer.initChannel (if user used ChannelInitializer)`

**执行**(register0 的 listener 触发):
```java
pipeline.invokeHandlerAddedIfNeeded();                                  // ★ 触发 handlerAdded -> ChannelInitializer.initChannel (if used)
```

**触发**:`register0` 的 listener 中 `invokeHandlerAddedIfNeeded`。
**返回**:无。
**副作用**:
- pipeline 中所有 handler 的 `handlerAdded` 被调
- 如果用户的 `handler` 是 `ChannelInitializer`,此时跑 `initChannel`,装业务 handler,然后自我移除
**语义**:与服务端相似,但客户端 `Bootstrap.init` 已直接装了 `config.handler()`(步骤 8)。如果用户的 handler 是 `ChannelInitializer`,这一步才会跑它的 `initChannel`。

#### 13. `AU -> PL: fireChannelRegistered()`

**执行**:
```java
safeSetSuccess(promise);
pipeline.fireChannelRegistered();                                       // ★ 触发 channelRegistered 沿 pipeline 入站传播
```

**触发**:`register0` 的 listener 中。
**返回**:无。
**副作用**:`channelRegistered` 事件沿 pipeline 入站传播,每个 `ChannelInboundHandler` 的 `channelRegistered` 被调。
**语义**:与服务端完全相同。用户 handler 可以在 `channelRegistered` 中做注册后的初始化。注意此时 channel 还没 connect,`isActive()` 为 false。

#### 14. note: `isActive() == false`, channelActive NOT fired here

**执行**:
```java
if (isActive()) {                                                       // 此时未 connect,isActive()=false
    if (firstRegistration) {
        pipeline.fireChannelActive();                                   // ★ 跳过(条件不满足)
    } else if (config().isAutoRead()) {
        beginRead();
    }
}
```

**说明**:`isActive()` 此时为 false(`NioSocketChannel.isActive()` = `ch.isOpen() && ch.isConnected()`,channel 未 connect)。`channelActive` 要等到 Phase 5 的 `connect` 成功后 `isActive()` 变 true 时才触发。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `AbstractChannel.eventLoop` | EL(永久绑定) |
| `AbstractNioChannel.registration` | `IoRegistrationWrapper(DefaultNioRegistration)` |
| JDK `SelectionKey` | 已创建,落在 EL selector 上,`interestOps=0` |
| `SelectionKey.attachment` | `DefaultNioRegistration` 自身 |
| `ChannelPipeline` | `config.handler()` 已装(若是 `ChannelInitializer`,已跑 `initChannel` 并自我移除) |
| `neverRegistered` | false |
| `registered` | true |
| `isActive()` | false(未 connect) |
| EventLoop 工作线程 | 已启动,正在 `SingleThreadIoEventLoop.run()` 主循环 |

---

## Phase 5:connect + channelActive

### Phase 概览

- **起点**:`doResolveAndConnect` 中 `regFuture.isDone() == true`,调 `doResolveAndConnect0` → `doConnect`。
- **终点**:TCP 连接建立,`isActive()` 变 true,`channelActive` 触发,`OP_READ` 提交给 selector。
- **关键动作**:
  1. `doConnect` 把 connect 任务串到 EL 线程。
  2. `AbstractNioUnsafe.connect` 调 `doConnect`(JDK `SocketChannel.connect`,非阻塞)。
  3. 若立即连上(`doConnect` 返回 true):直接 `fulfillConnectPromise` → `fireChannelActive` → `doBeginRead` → 提交 `OP_READ`。
  4. 若未立即连上(`doConnect` 返回 false):提交 `OP_CONNECT`,等 selector 通知;下次 select 命中 `OP_CONNECT` → `finishConnect` → `doFinishConnect`(JDK `SocketChannel.finishConnect`)→ `fulfillConnectPromise` → `fireChannelActive` → `doBeginRead` → 提交 `OP_READ`。
- **线程切换点**:步骤 1 在用户线程提交任务,步骤 2 起在 EL 线程执行。
- **与服务端差异**:服务端 `bind` 立即成功(本地操作);客户端 `connect` 是非阻塞的,可能需要两步(发起 + finishConnect),复杂度更高。

### 时序解析

#### 1. `B -> EL: doConnect -> execute(() -> channel.connect(remoteAddress, promise))`

**执行**:
```java
// io/netty/bootstrap/Bootstrap.java
private static void doConnect(
        final SocketAddress remoteAddress, final SocketAddress localAddress, final ChannelPromise connectPromise) {

    final Channel channel = connectPromise.channel();
    channel.eventLoop().execute(new Runnable() {                          // ★ 把 connect 任务串到 EL 线程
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

**触发**:`doResolveAndConnect0` 中(地址解析完成后)。
**返回**:无;通过 promise 异步通知。
**副作用**:把 `channel.connect` 任务提交到 EL 线程。
**语义**:与服务端 `doBind0` 类似,只是把 `channel.bind` 换成 `channel.connect`。`channel.eventLoop()` 返回 Phase 4 步骤 1 绑定的 EL。`execute` 把 connect 任务串到 EL 线程,确保 `doConnect` 在 EL 线程执行(避免 JDK `SocketChannel.connect` 在多线程下的问题)。`CLOSE_ON_FAILURE` listener:connect 失败则自动关闭 channel。`channel.connect(...)` 沿 pipeline 出站传播,最终调到 `unsafe.connect`。

#### 2. `EL -> AU: unsafe().connect(remoteAddress, localAddress, promise)`

**执行**:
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

        boolean wasActive = isActive();                                  // ★ false(还没 connect)
        if (doConnect(remoteAddress, localAddress)) {                    // ★ → 步骤 3
            fulfillConnectPromise(promise, wasActive);                    // ★ 立即连上,→ 步骤 4
        } else {
            connectPromise = promise;                                     // ★ 存 promise,等 finishConnect 时用
            requestedRemoteAddress = remoteAddress;

            // Schedule connect timeout.
            final int connectTimeoutMillis = config().getConnectTimeoutMillis();
            if (connectTimeoutMillis > 0) {
                connectTimeoutFuture = eventLoop().schedule(new Runnable() {   // ★ 超时定时器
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

            promise.addListener(new ChannelFutureListener() {             // ★ 监听 cancel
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

**触发**:pipeline 出站传播 `connect` 到 head,head 调 `unsafe.connect`。
**返回**:无;通过 promise 异步通知。
**副作用**:
- `wasActive` 记录 connect 前的 active 状态(false)
- 调 `doConnect`,根据返回值走两条路
- 若未连上:存 `connectPromise`、`requestedRemoteAddress`;起 `connectTimeoutFuture` 定时器(`ConnectTimeoutException`);挂 cancel listener
**语义**:**这是客户端 connect 的核心方法**。`doConnect` 返回 true 表示立即连上(本地连接或快速连接),直接 `fulfillConnectPromise`;返回 false 表示非阻塞 connect 进行中,需要等 `OP_CONNECT` 就绪后 `finishConnect`。`connectTimeoutMillis`(默认 30 秒)是连接超时,超时后用 `ConnectTimeoutException` fail promise 并关闭 channel。`cancel` listener 处理用户取消 connect 的情况。

#### 3. `AU -> SC: doConnect(remoteAddress, localAddress) — SocketUtils.connect(javaChannel(), remote); if !connected: addAndSubmit(NioIoOps.CONNECT)`

**执行**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected boolean doConnect(SocketAddress remoteAddress, SocketAddress localAddress) throws Exception {
    if (localAddress != null) {
        doBind0(localAddress);                                           // 若指定本地地址,先 bind
    }

    boolean success = false;
    try {
        boolean connected = SocketUtils.connect(javaChannel(), remoteAddress);   // ★ JDK SocketChannel.connect (非阻塞)
        if (!connected) {
            addAndSubmit(NioIoOps.CONNECT);                              // ★ 未连上,提交 OP_CONNECT
        }
        success = true;
        return connected;
    } finally {
        if (!success) {
            doClose();                                                   // 失败则关闭
        }
    }
}

private void doBind0(SocketAddress localAddress) throws Exception {
    SocketUtils.bind(javaChannel(), localAddress);                       // JDK SocketChannel.bind
}
```

**触发**:`AbstractNioUnsafe.connect` 中 `doConnect(remoteAddress, localAddress)`。
**返回**:true(立即连上)、false(非阻塞 connect 进行中)。
**副作用**:
- 若指定 `localAddress`,先 `doBind0` 把 channel 绑到本地地址
- JDK `SocketChannel.connect` 发起 TCP 三次握手(非阻塞,可能立即返回未连上)
- 若未连上,`addAndSubmit(NioIoOps.CONNECT)` 提交 `OP_CONNECT` 给 selector
**语义**:**非阻塞 connect 的核心**:JDK `SocketChannel.connect` 在非阻塞模式下立即返回:
- 返回 true:连接已建立(通常是本地回环或之前已连接)
- 返回 false:连接进行中,需要后续 `finishConnect` 确认
`addAndSubmit(NioIoOps.CONNECT)` 让 selector 监听 `OP_CONNECT`,当 TCP 三次握手完成时 selector 报告就绪。`finally` 里的 `doClose` 确保异常时 channel 被关闭,避免 FD 泄漏。

#### 4. (alt: 立即连上) `AU -> AU: fulfillConnectPromise(promise, wasActive); isActive()=true -> fireChannelActive()`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
private void fulfillConnectPromise(ChannelPromise promise, boolean wasActive) {
    if (promise == null) {
        // Closed via cancellation and the promise has been notified already.
        return;
    }

    // Get the state as trySuccess() may trigger an ChannelFutureListener that will close the Channel.
    // We still need to ensure we call fireChannelActive() in this case.
    boolean active = isActive();                                         // ★ 此时 true(已连上)

    // trySuccess() will return false if a user cancelled the connection attempt.
    boolean promiseSet = promise.trySuccess();                           // ★ 设 promise 成功

    // Regardless if the connection attempt was cancelled, channelActive() event should be triggered,
    // because what happened is what happened.
    if (!wasActive && active) {
        pipeline().fireChannelActive();                                  // ★ 触发 channelActive
    }

    // If a user cancelled the connection attempt, close the channel, which is followed by channelInactive().
    if (!promiseSet) {
        close(voidPromise());                                            // 用户取消则关闭
    }
}
```

**触发**:`doConnect` 返回 true 时,`AbstractNioUnsafe.connect` 中调 `fulfillConnectPromise(promise, wasActive)`。
**返回**:无;通过 `promise.trySuccess()` 触发用户 listener。
**副作用**:
- `promise.trySuccess()` 通知用户 connect 成功
- `wasActive=false && active=true` → `fireChannelActive` 触发
**语义**:**这是 connect 成功后的统一收尾方法**(立即连上和 finishConnect 后都调它)。`trySuccess` 返回 false 表示用户在 connect 完成前取消了 promise,此时仍然 fire `channelActive`(因为连接确实建立了),但紧接着 `close` 关闭 channel。`!wasActive && active` 检查避免重复 fire `channelActive`。

#### 5. (alt: 未立即连上) `AU -> NH: addAndSubmit(NioIoOps.CONNECT) — key.interestOps |= OP_CONNECT`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // 当前是 0
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // 0 | OP_CONNECT = OP_CONNECT
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

`registration().submit(...)` 调到 `DefaultNioRegistration.submit`:
```java
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // ★ JDK key.interestOps(OP_CONNECT)
    return v;
}
```

**触发**:`doConnect` 中 `addAndSubmit(NioIoOps.CONNECT)`。
**返回**:新的 ops 值。
**副作用**:**JDK `SelectionKey.interestOps = OP_CONNECT`**,selector 开始监听连接完成事件。
**语义**:与服务端 `doBeginRead` 提交 `OP_ACCEPT` 同一机制,只是这里提交 `OP_CONNECT`(8)。selector 监听 `OP_CONNECT`,当 TCP 三次握手完成、socket 可写时,selector 报告 `OP_CONNECT` 就绪。

#### 5b. (alt: 未立即连上,后续 selector 命中 OP_CONNECT) `NH -> NAU: AbstractNioUnsafe.handle — (readyOps & CONNECT) -> finishConnect()`

**执行**:EL 主循环(详见 Phase 6 步骤 1-4)select 命中 `OP_CONNECT`,`processSelectedKey` 通过 attachment 拿到 `DefaultNioRegistration`,调 `handle(k.readyOps())`,最终调到 `AbstractNioUnsafe.handle`:

```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public void handle(IoRegistration registration, IoEvent event) {
    try {
        NioIoEvent nioEvent = (NioIoEvent) event;
        NioIoOps nioReadyOps = nioEvent.ops();

        if (nioReadyOps.contains(NioIoOps.CONNECT)) {                    // ★ OP_CONNECT 就绪
            removeAndSubmit(NioIoOps.CONNECT);                           // ★ 摘掉 OP_CONNECT
            unsafe().finishConnect();                                    // ★ → 步骤 5c
        }

        if (nioReadyOps.contains(NioIoOps.WRITE)) {
            forceFlush();
        }

        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // 通常 OP_CONNECT 不会同时有 READ
        }
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**触发**:EL 主循环 `processSelectedKey` 中 `registration.handle(readyOps)`。
**返回**:无。
**副作用**:无;按 readyOps 分发。
**语义**:**这是 connect 完成的回调点**。selector 报告 `OP_CONNECT` 就绪时,先 `removeAndSubmit(NioIoOps.CONNECT)` 摘掉 `OP_CONNECT`(否则 selector 会一直报告它),然后调 `finishConnect` 确认连接。

#### 5c. `NAU -> SC: doFinishConnect() — javaChannel().finishConnect()`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public final void finishConnect() {
    // Note this method is invoked by the event loop only if the connection attempt was
    // neither cancelled nor timed out.
    assert eventLoop().inEventLoop();

    try {
        boolean wasActive = isActive();                                  // false(还没真正连上)
        doFinishConnect();                                               // ★ → 步骤 5d
        fulfillConnectPromise(connectPromise, wasActive);                // ★ → 步骤 4(同立即连上分支)
    } catch (Throwable t) {
        fulfillConnectPromise(connectPromise, annotateConnectException(t, requestedRemoteAddress));
    } finally {
        if (connectTimeoutFuture != null) {
            connectTimeoutFuture.cancel(false);                          // 取消超时定时器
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

**触发**:`AbstractNioUnsafe.handle` 中 `unsafe().finishConnect()`。
**返回**:无;通过 `connectPromise` 异步通知。
**副作用**:
- `wasActive = isActive()`(false)
- `doFinishConnect` 调 JDK `SocketChannel.finishConnect` 确认连接
- `fulfillConnectPromise` 触发 `channelActive`、设 promise 成功
- 取消 `connectTimeoutFuture`
- `connectPromise = null`(清理)
**语义**:**非阻塞 connect 的确认步骤**。JDK `SocketChannel.finishConnect` 在非阻塞模式下:
- 返回 true:连接已建立
- 返回 false:连接还在进行中(本例抛 `UnsupportedOperationException`,因为 Netty 期望它一定返回 true —— selector 报告 `OP_CONNECT` 就绪意味着连接已建立)
`fulfillConnectPromise` 与立即连上分支是同一个方法(步骤 4),从这里开始两条路径汇合。

#### 5d. `NAU -> NAU: fulfillConnectPromise(promise, wasActive); isActive()=true -> fireChannelActive()`

**说明**:见步骤 4。立即连上和 finishConnect 后都调 `fulfillConnectPromise`,触发 `channelActive`。

#### 6. `PL -> AU/NAU: head.channelActive -> beginRead()`

**执行**:`fireChannelActive` 沿 pipeline 入站传播到 head context,head 调 `channel.beginRead()`:

```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void beginRead() {
    assertEventLoop();

    try {
        doBeginRead();                                                   // ★ → 步骤 7
    } catch (final Exception e) {
        invokeLater(() -> pipeline.fireExceptionCaught(e));
        close(voidPromise());
    }
}
```

**触发**:head context 在 `channelActive` 中调 `channel.beginRead()`。
**返回**:无。
**副作用**:无;只是调用 `doBeginRead`。
**语义**:与服务端完全相同。head context 在 `channelActive` 时自动调 `beginRead`,让 channel 开始监听读事件。`autoRead` 默认 true,所以总是自动开始读。

#### 7. `AU -> AN: doBeginRead()`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
@Override
protected void doBeginRead() throws Exception {
    IoRegistration registration = this.registration;
    if (registration == null || !registration.isValid()) {
        return;
    }

    readPending = true;

    addAndSubmit(readOps);                                                // ★ 提交 OP_READ
}
```

**触发**:`AbstractUnsafe.beginRead` 中 `doBeginRead`。
**返回**:无。
**副作用**:`readPending = true`,标记有未完成的读。
**语义**:`readOps` 是 `AbstractNioChannel` 构造时存的 `NioIoOps.READ`(见 Phase 2-3 步骤 7,由 `AbstractNioByteChannel` 硬编码传入)。`addAndSubmit` 把它提交给 registration,让 selector 监听 `OP_READ`。

#### 8. `AN -> NH: registration.submit(OP_READ) — addAndSubmit(readOps)`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // 当前是 0(立即连上)或已摘掉 OP_CONNECT
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // interestOps | OP_READ
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

**触发**:`doBeginRead` 中 `addAndSubmit(readOps)`。
**返回**:无。
**副作用**:无字段变化;计算新 ops 并提交给 registration。
**语义**:`selectionKey().interestOps()` 返回当前 ops(0 或之前提交过的值)。`NioIoOps.valueOf(interestOps).with(addOps)` 计算新 ops = `interestOps | OP_READ`。然后 `registration().submit(...)` 调到 `DefaultNioRegistration.submit`。

#### 9. `NH -> JDK: key.interestOps(OP_READ)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // ★ JDK key.interestOps(OP_READ)
    return v;
}
```

**触发**:`addAndSubmit` 中 `registration().submit(...)`。
**返回**:新的 ops 值(`OP_READ` = 1)。
**副作用**:**JDK `SelectionKey.interestOps` 包含 `OP_READ`**,selector 开始监听读事件。
**语义**:与服务端完全相同。从这一刻起,selector 在 select 时如果检测到 `OP_READ` 就绪(对端发数据),就把这个 key 加到 selectedKeys 中,Phase 6 的 `processSelectedKeys` 会处理它。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| JDK `SocketChannel` | 已连接到对端,TCP 三次握手完成 |
| `isActive()` | true |
| JDK `SelectionKey.interestOps` | `OP_READ` (1)(若走非阻塞 connect 分支,`OP_CONNECT` 已摘掉) |
| `readPending` | true |
| `connectPromise` | null(已清理) |
| `connectTimeoutFuture` | null(已取消) |
| pipeline 状态 | 已 fire `channelActive`,所有 handler 已就位 |
| 用户代码 | `b.connect(...).sync()` 返回;`f.channel().closeFuture().sync()` 阻塞等待关闭 |

---

## Phase 6:客户端 channel 上的业务读

### Phase 概览

- **起点**:对端发数据,EL selector 命中 `OP_READ`。
- **终点**:字节通过 `fireChannelRead` 传给业务 handler,业务处理后调 `ctx.writeAndFlush` 回响应(进入 Phase 7)。
- **关键动作**:
  1. `SingleThreadIoEventLoop.run` 循环跑 `runIo` + `runAllTasks`。
  2. `NioIoHandler.run` 用 `selectStrategy` 决定 select 策略,调 `selector.select(timeout)`。
  3. `processSelectedKeys` 遍历就绪 key,对每个调 `processSelectedKey`。
  4. `processSelectedKey` 通过 attachment 拿到 `DefaultNioRegistration`,调 `handle(readyOps)`。
  5. `DefaultNioRegistration.handle` 调 `AbstractNioUnsafe.handle`,按 ops 分发到 `read()`。
  6. `NioByteUnsafe.read` 循环读字节到 `ByteBuf`,通过 `fireChannelRead` 传给 pipeline。
- **与服务端差异**:服务端 Phase 6 是 accept 循环(`NioMessageUnsafe.read` 接受新连接);客户端 Phase 6 是直接读字节(`NioByteUnsafe.read`)。客户端没有"accept 出子 channel 再交给 worker"这一步,所有读写都在本 channel 上完成。

### 时序解析

#### 1. note: EL main loop — `SingleThreadIoEventLoop.run()`

**执行**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
protected void run() {
    assert inEventLoop();
    ioHandler.initialize();                                              // NioIoHandler.initialize(空实现)
    do {
        runIo();                                                         // ★ → 步骤 3
        if (isShuttingDown()) {
            ioHandler.prepareToDestroy();
        }
        runAllTasks(maxTaskProcessingQuantumNs);                         // ★ 跑普通任务
    } while (!confirmShutdown() && !canSuspend());                       // ★ 退出条件
}
```

**触发**:EventLoop 线程启动后进入(Phase 4 步骤 1 的 `execute` 触发懒启动)。
**返回**:无;线程运行直到 `confirmShutdown()` 返回 true 或 `canSuspend()` 返回 true。
**副作用**:无字段变化;循环执行 IO 与任务。
**语义**:与服务端完全相同。Netty 的"事件循环"模式 —— IO 与任务交替执行。`runIo` 处理 selector 就绪事件,`runAllTasks` 跑队列中的普通任务。

#### 2. `loop until shutdown:`

**说明**:主循环 `do { ... } while (...)`。

#### 3. `EL -> NH: runIo() -> ioHandler.run(context)`

**执行**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
protected int runIo() {
    assert inEventLoop();
    return ioHandler.run(context);                                        // ★ NioIoHandler.run
}
```

**触发**:主循环中 `runIo()`。
**返回**:处理的 IO 事件数。
**副作用**:无;委托给 ioHandler。
**语义**:与服务端完全相同。

#### 4. `NH -> JDK: selectStrategy.calculateStrategy; selectNow() / select(timeout)`

**执行**:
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
                    select(context, wakenUp.getAndSet(false));            // ★ 阻塞在 JDK selector 上
                    if (wakenUp.get()) selector.wakeup();
                    // fall through
                default:
            }
        } catch (IOException e) {
            rebuildSelector0();                                          // selector 损坏,重建
            handleLoopException(e);
            return 0;
        }

        cancelledKeys = 0;
        needsToSelectAgain = false;
        handled = processSelectedKeys();                                 // ★ → 步骤 6
    } catch (Error e) { throw e; }
      catch (Throwable t) { handleLoopException(t); }
    return handled;
}
```

**触发**:`runIo` 中 `ioHandler.run(context)`。
**返回**:处理的 IO 事件数。
**副作用**:无;调 select 与 processSelectedKeys。
**语义**:与服务端完全相同。`selectStrategy.calculateStrategy` 决定策略:`CONTINUE`(空转返回)、`SELECT`(调 select 阻塞)。`wakenUp` AtomicBoolean 减少 `selector.wakeup()` 调用(expensive syscall)。

#### 5. `JDK --> NH: readyKeys`

**说明**:selector 返回就绪的 SelectionKey 集合。由于 Phase 0-1 已替换 `selectedKeys` 为 `SelectedSelectionKeySet`,实际数据存在数组里。

#### 6. `NH -> NH: processSelectedKeysOptimized()`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
private int processSelectedKeys() {
    if (selectedKeys != null) return processSelectedKeysOptimized();     // 通常走优化路径
    return processSelectedKeysPlain(selector.selectedKeys());
}

private int processSelectedKeysOptimized() {
    int handled = 0;
    for (int i = 0; i < selectedKeys.size; ++i) {
        final SelectionKey k = selectedKeys.keys[i];
        selectedKeys.keys[i] = null;                                     // 帮 GC
        processSelectedKey(k);                                          // ★ → 步骤 7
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

**触发**:`NioIoHandler.run` 中 `processSelectedKeys()`。
**返回**:处理的 key 数。
**副作用**:遍历 `selectedKeys.keys` 数组,对每个 key 调 `processSelectedKey`。
**语义**:与服务端完全相同。`needsToSelectAgain` 在 `DefaultNioRegistration.cancel` 中累计 cancelledKeys 超过 `CLEANUP_INTERVAL` 时设为 true,强制重新 select 清理 selector 内部缓存。

#### 7. `NH -> NH: processSelectedKey(k) — registration.handle(readyOps)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
private void processSelectedKey(SelectionKey k) {
    final DefaultNioRegistration registration = (DefaultNioRegistration) k.attachment();   // ★ Phase 4 步骤 9 存的 attachment
    if (!registration.isValid()) {
        try { registration.handle.close(); } catch (Exception e) { ... }
        return;
    }
    registration.handle(k.readyOps());                                  // ★ → 步骤 8
}
```

**触发**:`processSelectedKeysOptimized` 中。
**返回**:无。
**副作用**:无;取 attachment 调 `handle`。
**语义**:与服务端完全相同。JDK `SelectionKey` 的 attachment 是 Phase 4 步骤 9 存的 `DefaultNioRegistration` 自身。

#### 8. `NH -> NAU: AbstractNioUnsafe.handle — NioByteUnsafe.read`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
void handle(int ready) {
    if (!isValid()) return;
    handle.handle(this, NioIoOps.eventOf(ready));                        // ★ AbstractNioUnsafe.handle
}
```

```java
// io/netty/channel/nio/AbstractNioChannel.java — AbstractNioUnsafe
@Override
public void handle(IoRegistration registration, IoEvent event) {
    try {
        NioIoEvent nioEvent = (NioIoEvent) event;
        NioIoOps nioReadyOps = nioEvent.ops();

        if (nioReadyOps.contains(NioIoOps.CONNECT)) {                    // 通常不会(connect 完成后已摘掉)
            removeAndSubmit(NioIoOps.CONNECT);
            unsafe().finishConnect();
        }

        if (nioReadyOps.contains(NioIoOps.WRITE)) {                      // OP_WRITE,Phase 7 用
            forceFlush();
        }

        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // ★ → 步骤 9(NioByteUnsafe.read)
        }
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**触发**:`DefaultNioRegistration.handle` 中 `handle.handle(...)`。
**返回**:无。
**副作用**:无;按 readyOps 分发。
**语义**:与服务端同一方法,但走 `READ` 分支(服务端 server channel 走 `ACCEPT` 分支)。`NioIoOps.READ_AND_ACCEPT` 是 `READ | ACCEPT` 的复合掩码,客户端 readyOps 含 `OP_READ`,命中此分支,调 `read()` —— 对 `NioSocketChannel` 是 `NioByteUnsafe.read`。

#### 9. `alt readyOps & READ: NAU -> NAU: NioByteUnsafe.read()`

**执行**:
```java
// io/netty/channel/nio/AbstractNioByteChannel.java — NioByteUnsafe
@Override
public final void read() {
    final ChannelConfig config = config();
    if (shouldBreakReadReady(config)) {                                 // 检查是否应中断读(比如 channel 关闭中)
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
            byteBuf = allocHandle.allocate(allocator);                  // 分配 ByteBuf
            allocHandle.lastBytesRead(doReadBytes(byteBuf));             // ★ → 步骤 10,JDK SocketChannel.read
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
            pipeline.fireChannelRead(byteBuf);                          // ★ → 步骤 11
            byteBuf = null;                                              // 防止 finally 中重复 release
        } while (allocHandle.continueReading());

        allocHandle.readComplete();
        pipeline.fireChannelReadComplete();                             // → 步骤 13

        if (close) {
            closeOnRead(pipeline);                                       // EOF,关闭 channel
        }
    } catch (Throwable t) {
        handleReadException(pipeline, byteBuf, t, close, allocHandle);
    } finally {
        if (!readPending && !config.isAutoRead()) {
            removeReadOp();                                              // autoRead 关则摘掉 OP_READ
        }
    }
}
```

**触发**:`AbstractNioUnsafe.handle` 中 `read()`。
**返回**:无。
**副作用**:
- 循环读字节到 `ByteBuf`
- 每个 `ByteBuf` 通过 `fireChannelRead` 传给 pipeline
- 读完后 `fireChannelReadComplete`
- EOF 则关闭 channel
**语义**:与服务端 `NioByteUnsafe.read` 完全相同(因为服务端的子 channel 也是 `NioSocketChannel`,用的也是 `NioByteUnsafe`)。循环读直到 `allocHandle.continueReading()` 返回 false(读配额用完或 buffer 满)。`allocHandle` 是 `AdaptiveRecvByteBufAllocator` 的句柄,会根据上次读的字节数动态调整下次分配的 buffer 大小。`byteBuf = null` 在 fire 后很重要 —— 防止 finally 中 `byteBuf.release()` 重复释放(buffer 已传给用户 handler,所有权转移)。

#### 10. `loop read batch: NAU -> SC: doReadBytes(byteBuf) — javaChannel().read(byteBuf)`

**执行**:
```java
// io/netty/channel/socket/nio/NioSocketChannel.java
@Override
protected int doReadBytes(ByteBuf byteBuf) throws Exception {
    final RecvByteBufAllocator.Handle allocHandle = unsafe().recvBufAllocHandle();
    allocHandle.attemptedBytesRead(byteBuf.writableBytes());
    return byteBuf.writeBytes(javaChannel(), allocHandle.attemptedBytesRead());   // ★ JDK SocketChannel.read(buf)
}
```

**触发**:`NioByteUnsafe.read` 中 `doReadBytes(byteBuf)`。
**返回**:读到的字节数(0 表示没数据,负数表示 EOF)。
**副作用**:读到的字节写入 `byteBuf`。
**语义**:`byteBuf.writeBytes(javaChannel(), attemptedBytesRead)` 是 `ByteBuf` 的方法,内部调 `JDK SocketChannel.read(ByteBuffer)`。`attemptedBytesRead` 是 `byteBuf.writableBytes()`,即 buffer 剩余可写空间。返回值是 JDK `SocketChannel.read` 的返回(读到字节数,0 表示无数据,-1 表示 EOF)。

#### 11. `NAU -> PL: fireChannelRead(byteBuf)`

**执行**:
```java
// NioByteUnsafe.read 中
pipeline.fireChannelRead(byteBuf);                                      // ★ 沿 pipeline 入站传播
```

**触发**:`NioByteUnsafe.read` 中每次读到数据后。
**返回**:无。
**副作用**:`channelRead` 事件沿 pipeline 入站传播,业务 handler 的 `channelRead` 被调。
**语义**:**这是业务 handler 接收数据的入口**。用户在 `channelRead(byteBuf)` 中处理字节(比如解码、业务逻辑、生成响应)。`ByteBuf` 的所有权转给用户 handler —— 用户必须释放(`ReferenceCountUtil.release`),或者传给下游 handler(通过 `ctx.fireChannelRead`)。

#### 12. `PL -> U: business handler.channelRead(msg)`

**说明**:业务 handler 在 `channelRead` 中处理字节。典型模式:
- `ByteToMessageDecoder` 把字节解码成 POJO
- `SimpleChannelInboundHandler` 处理 POJO
- 处理完后调 `ctx.writeAndFlush(response)` 发响应(进入 Phase 7)

#### 13. `NAU -> PL: fireChannelReadComplete()`

**执行**:
```java
// NioByteUnsafe.read 末尾
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // ★ 触发 channelReadComplete
```

**触发**:`NioByteUnsafe.read` 末尾。
**返回**:无。
**副作用**:`channelReadComplete` 事件沿 pipeline 传播。
**语义**:表示"这一批 read 结束"。用户可以在此时做批量处理,比如 `flush` 累积的响应。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| client `SelectionKey.interestOps` | `OP_READ`(持续监听) |
| `ChannelOutboundBuffer` | 空(若业务没 write)或有未发送消息(若 write 了) |
| 业务流量 | 持续读写,直到 channel 关闭 |

---

## Phase 7:客户端 channel 上的业务写

### Phase 概览

- **起点**:业务 handler 调 `ctx.writeAndFlush(msg)` 发响应。
- **终点**:消息写到 JDK `SocketChannel`,缓冲满时设 `OP_WRITE` 等下次可写。
- **关键动作**:
  1. `ctx.writeAndFlush(msg)` 沿 pipeline 出站传播,经编码后落到 `ChannelOutboundBuffer`。
  2. `flush` 触发 `AbstractNioByteChannel.doWrite`,循环写消息到 JDK channel。
  3. 写完则从 buffer 移除;没写完则设 `OP_WRITE`。
  4. 下次 select 命中 `OP_WRITE` → `forceFlush` 重试。
- **与服务端差异**:无差异。服务端子 channel 与客户端 channel 都是 `NioSocketChannel`,写路径完全相同。

### 时序解析

#### 1. `U -> PL: ctx.writeAndFlush(msg)`

**说明**:业务 handler 调 `ctx.writeAndFlush(msg)` 发响应。消息沿 pipeline **出站**传播,经过编码器(如 `MessageToByteEncoder` 把 POJO 编码成 ByteBuf),最终调到 `unsafe.write` 把消息加入 `ChannelOutboundBuffer`,然后 `unsafe.flush` 触发实际写。

#### 2. `PL -> SC: AbstractNioByteChannel.doWrite(outboundBuffer) — javaChannel().write(...)`

**执行**:
```java
// io/netty/channel/nio/AbstractNioByteChannel.java
@Override
protected void doWrite(ChannelOutboundBuffer in) throws Exception {
    int writeSpinCount = config().getWriteSpinCount();                   // 默认 16,单次写重试次数
    int msgCount = 0;
    do {
        Object msg = in.current();                                       // 取队首消息
        if (msg == null) {
            // 队列空,写完
            break;
        }
        msgCount += writeSpinCount < 0 ?
                Integer.MAX_VALUE : doWriteInternal(in, msg);            // ★ → 步骤 2b
    } while (msgCount > 0);
    in.progress(msgCount);

    if (msgCount > 0) {
        // 没写完,设 OP_WRITE
        incompleteWrite(msgCount < 0);                                   // ★ → 步骤 3
    }
}

// 步骤 2b
private int doWriteInternal(ChannelOutboundBuffer in, Object msg) throws Exception {
    if (msg instanceof ByteBuf) {
        ByteBuf buf = (ByteBuf) msg;
        if (!buf.isReadable()) {
            in.remove();                                                 // 空 buffer,移除
            return 0;
        }

        final int localFlushedAmount = doWriteBytes(buf);                // ★ JDK SocketChannel.write
        if (localFlushedAmount > 0) {
            in.progress(localFlushedAmount);                             // 更新进度
            if (!buf.isReadable()) {
                in.remove();                                             // 写完,移除
            }
            return 1;
        }
    } else if (msg instanceof FileRegion) {
        // FileRegion 处理(零拷贝)
        ...
    }
    // 不支持的消息类型
    throw new UnsupportedOperationException(...);
}

protected final void incompleteWrite(boolean setOpWrite) {
    if (setOpWrite) {
        setOpWrite();                                                    // → 步骤 3
    } else {
        clearOpWrite();
        eventLoop().execute(flushTask);                                  // 稍后再试
    }
}

protected final void setOpWrite() {
    final IoRegistration registration = registration();
    if (!registration.isValid()) return;
    addAndSubmit(NioIoOps.WRITE);                                        // ★ 提交 OP_WRITE
}
```

**触发**:`unsafe.flush0` 调 `doWrite(outboundBuffer)`。
**返回**:无。
**副作用**:
- 循环写 `ChannelOutboundBuffer` 中的消息到 JDK channel
- 写完则从 buffer 移除
- 没写完则设 `OP_WRITE`,等下次 selector 通知可写
**语义**:与服务端完全相同。`writeSpinCount` 限制单次写循环次数,防止一个 channel 写太多饿死其他 channel。`doWriteBytes` 调 `JDK SocketChannel.write(ByteBuffer)`。如果返回 0(socket 缓冲满),`doWriteInternal` 返回 0 → `msgCount` 不增 → 循环退出 → `incompleteWrite(true)` → `setOpWrite()` 提交 `OP_WRITE`。

#### 3. `alt write buffer full: SC -> NH: addAndSubmit(WRITE) — key.interestOps |= OP_WRITE`

**执行**:见步骤 2 的 `setOpWrite` → `addAndSubmit(NioIoOps.WRITE)`,与 Phase 5 步骤 8 同一机制(走 `registration.submit` → `key.interestOps`)。差别是这次提交的是 `OP_WRITE`(8)。

#### 4. note: next select hits OP_WRITE -> forceFlush

**说明**:下次 EL selector 命中 `OP_WRITE`,回到 `AbstractNioUnsafe.handle`(Phase 6 步骤 8),这次 `nioReadyOps.contains(NioIoOps.WRITE)` 为 true,调 `forceFlush()`:

```java
// AbstractNioChannel.java — AbstractNioUnsafe
@Override
public final void forceFlush() {
    // 把 pending flush 标记为 half-flushed,立即重试 flush
    ...
    super.flush0();                                                      // → 又调到 doWrite
}
```

`forceFlush` 又调 `flush0` → `doWrite` 重试写,写完后 `clearOpWrite` 摘掉 `OP_WRITE`:

```java
// AbstractNioByteChannel.java
protected final void clearOpWrite() {
    final IoRegistration registration = registration();
    if (!registration.isValid()) return;
    removeAndSubmit(NioIoOps.WRITE);                                     // ★ 摘掉 OP_WRITE
}
```

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| client `SelectionKey.interestOps` | `OP_READ`(正常),或 `OP_READ | OP_WRITE`(缓冲满时) |
| `ChannelOutboundBuffer` | 写完后空,写不完时有未发送的消息 |
| 业务流量 | 持续读写,直到 channel 关闭 |

---

## Phase 8:关闭 channel

### Phase 概览

- **起点**:用户或业务 handler调 `channel.close()` 或 `ctx.close()`。
- **终点**:JDK channel 关闭,`SelectionKey` 取消,pipeline fire `channelInactive` + `channelUnregistered`。
- **关键动作**:
  1. `AbstractUnsafe.close` 标记 `closeInitiated`,置 `outboundBuffer = null` 禁止后续写。
  2. `doClose0` 调 `doClose`(`NioSocketChannel.doClose`),关闭 JDK channel。
  3. `fireChannelInactiveAndDeregister` → `deregister` → `doDeregister`。
  4. `doDeregister` 调 `registration.cancel()` → `key.cancel()`。
  5. pipeline fire `channelInactive` + `channelUnregistered`。
- **与服务端差异**:无差异。`NioSocketChannel.doClose` 比 `NioServerSocketChannel.doClose` 稍复杂(调 `super.doClose()` 处理 `AbstractChannel` 的清理,再关 JDK channel),但核心动作相同。

### 时序解析

#### 1. `U -> SC: channel.close() (or ctx.close())`

**说明**:业务 handler 或用户调 `channel.close()` / `ctx.close()`。`channel.close()` 沿 pipeline 出站传播,最终调到 `unsafe.close`。

#### 2. `SC -> AU: unsafe.close(promise)`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public void close(final ChannelPromise promise) {
    assertEventLoop();
    ClosedChannelException closedChannelException =
            StacklessClosedChannelException.newInstance(AbstractChannel.class, "close(ChannelPromise)");
    close(promise, closedChannelException, closedChannelException);     // ★ → 步骤 3
}
```

**触发**:pipeline 出站传播 `close` 到 head,head 调 `unsafe.close`。
**返回**:无;通过 promise 异步通知。
**副作用**:无;只是构造 `ClosedChannelException` 作为 cause,调三参版 `close`。
**语义**:与服务端完全相同。`StacklessClosedChannelException` 是 Netty 的"无栈"异常,只记录类名不记录栈,减少开销。

#### 3. `AU -> AU: closeInitiated = true; outboundBuffer = null`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
protected void close(final ChannelPromise promise, final Throwable cause,
                     final ClosedChannelException closeCause) {
    if (!promise.setUncancellable()) return;

    if (closeInitiated) {                                                // 已经在关
        if (closeFuture.isDone()) {
            safeSetSuccess(promise);                                     // 已关完,直接成功
        } else if (!(promise instanceof VoidChannelPromise)) {
            closeFuture.addListener(future -> promise.setSuccess());     // 挂 listener 等关完
        }
        return;
    }

    closeInitiated = true;                                               // ★ 标记开始关闭

    final boolean wasActive = isActive();
    final ChannelOutboundBuffer outboundBuffer = this.outboundBuffer;
    this.outboundBuffer = null;                                          // ★ 禁止后续 write/flush
    Executor closeExecutor = prepareToClose();                           // NIO 通常返回 null
    if (closeExecutor != null) {
        // 某些 transport(如 NIO 的 SO_LINGER)需要在专用 executor 上关闭
        closeExecutor.execute(() -> {
            try { doClose0(promise); }
            finally { invokeLater(() -> {
                if (outboundBuffer != null) {
                    outboundBuffer.failFlushed(cause, false);           // 失败所有 pending write
                    outboundBuffer.close(closeCause);
                }
                fireChannelInactiveAndDeregister(wasActive);            // → 步骤 6
            }); }
        });
    } else {
        // NIO 默认走这里 —— 在 EL 线程直接关
        try {
            doClose0(promise);                                           // ★ → 步骤 4
        } finally {
            if (outboundBuffer != null) {
                outboundBuffer.failFlushed(cause, false);                // 失败所有 pending write
                outboundBuffer.close(closeCause);
            }
        }
        if (inFlush0) {
            invokeLater(() -> fireChannelInactiveAndDeregister(wasActive));
        } else {
            fireChannelInactiveAndDeregister(wasActive);                 // ★ → 步骤 6
        }
    }
}
```

**触发**:`AbstractUnsafe.close(promise)` 中调三参版 `close`。
**返回**:无;通过 promise 异步通知。
**副作用**:
- `closeInitiated = true`(防止重复关闭)
- `outboundBuffer = null`(后续 write 直接失败)
- `wasActive` 记录关前状态
**语义**:与服务端完全相同。**幂等设计** —— `closeInitiated` 防止重复关闭。`outboundBuffer = null` 是关键 —— 后续 `write` 检查 `outboundBuffer == null` 直接 fail。`prepareToClose()` 在 NIO 默认返回 null,但 `NioSocketChannel` 在配置了 `SO_LINGER > 0` 时返回专用 executor。

#### 4. `AU -> SC: doClose0 -> doClose() — javaChannel().close()`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void doClose0(ChannelPromise promise) {
    try {
        doClose();                                                       // ★ → 步骤 5
        closeFuture.setClosed();                                         // ★ 标记 closeFuture 完成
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
    super.doClose();                                                     // AbstractNioByteChannel.doClose(处理半关闭等)
    javaChannel().close();                                               // ★ JDK SocketChannel.close()
}
```

**触发**:`AbstractUnsafe.close` 中 `doClose0(promise)`。
**返回**:无;通过 promise 通知。
**副作用**:**JDK channel 已关闭**,FD 释放。
**语义**:`NioSocketChannel.doClose` 比 `NioServerSocketChannel.doClose` 多调一次 `super.doClose()`(处理半关闭、`outputShutdown` 等),但核心仍是 `javaChannel().close()`。`closeFuture.setClosed()` 通知所有等 `closeFuture` 的(比如用户的 `f.channel().closeFuture().sync()`)。

#### 5. `AU -> AU: closeFuture.setClosed()`

**说明**:见步骤 4。`closeFuture.setClosed()` 触发所有等 channel 关闭的 listener(比如 `f.channel().closeFuture().sync()` 在用户代码中返回)。

#### 6. `AU -> PL: fireChannelInactiveAndDeregister`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void fireChannelInactiveAndDeregister(final boolean wasActive) {
    deregister(voidPromise(), wasActive && !isActive());                // ★ → 步骤 7
}
```

**触发**:`AbstractUnsafe.close` 中。
**返回**:无。
**副作用**:无;调 `deregister`。
**语义**:`wasActive && !isActive()` 表示"如果关前是 active,关后变 inactive,需要 fire channelInactive"。

#### 7. `AU -> AN: doDeregister()`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void deregister(final ChannelPromise promise, final boolean fireChannelInactive) {
    if (!promise.setUncancellable()) return;
    if (!registered) { safeSetSuccess(promise); return; }

    invokeLater(new Runnable() {
        @Override
        public void run() {
            try {
                doDeregister();                                          // ★ → 步骤 8
            } catch (Throwable t) {
                logger.warn("Unexpected exception occurred while deregistering a channel.", t);
            } finally {
                if (fireChannelInactive) {
                    pipeline.fireChannelInactive();                      // ★ → 步骤 9
                }
                if (registered) {
                    registered = false;
                    pipeline.fireChannelUnregistered();                 // ★ → 步骤 9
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
        this.registration = null;                                        // ★ 清字段
        registration.cancel();                                           // ★ → 步骤 8b
    }
}
```

**触发**:`fireChannelInactiveAndDeregister` → `deregister`。
**返回**:无。
**副作用**:`AbstractNioChannel.registration = null`,调 `registration.cancel()`。
**语义**:`invokeLater` 而不是直接调,是为了避免在 deregister 过程中用户又调 `pipeline.xxx` 导致嵌套。`doDeregister` 取出 registration,清字段(防止重复 cancel),调 `cancel`。

#### 8. `AN -> NH: registration.cancel() — key.cancel()`

**执行**(步骤 8b):
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public boolean cancel() {
    if (!canceled.compareAndSet(false, true)) return false;             // 幂等
    key.cancel();                                                        // ★ JDK key.cancel()
    cancelledKeys++;
    if (cancelledKeys >= CLEANUP_INTERVAL) {                             // 累计 cancel 超过阈值
        cancelledKeys = 0;
        needsToSelectAgain = true;                                       // 标记需要重新 select
    }
    handle.unregistered();                                               // 回调 AbstractNioUnsafe.unregistered
    return true;
}
```

**触发**:`doDeregister` 中 `registration.cancel()`。
**返回**:true(取消成功),false(已取消过)。
**副作用**:**JDK `SelectionKey` 已取消**,selector 下次 select 时清理。
**语义**:与服务端完全相同。`canceled` 用 `AtomicBoolean` 保证幂等。`key.cancel()` 标记 key 无效,selector 下次 select 时把它从 keys 中移除。`cancelledKeys++` 累计,超过 `CLEANUP_INTERVAL`(256)则设 `needsToSelectAgain = true` —— 在 Phase 6 步骤 6 的 `processSelectedKeysOptimized` 中检测到这个标志会重新 select,清理 selector 内部缓存。

#### 9. `AU -> PL: fireChannelUnregistered()`

**执行**:见步骤 7 的 `deregister` listener:
```java
if (fireChannelInactive) {
    pipeline.fireChannelInactive();
}
if (registered) {
    registered = false;
    pipeline.fireChannelUnregistered();
}
```

**触发**:`deregister` 的 `invokeLater` 中。
**返回**:无。
**副作用**:`channelInactive` 与 `channelUnregistered` 事件沿 pipeline 传播。
**语义**:channel 完全拆解。用户 handler 可以在 `channelInactive` 中做清理(比如关闭数据库连接、保存状态)。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| JDK `SocketChannel` | 已关闭,FD 已释放 |
| JDK `SelectionKey` | 已取消,下次 select 时清理 |
| `AbstractNioChannel.registration` | null |
| `registered` | false |
| `closeInitiated` | true |
| `closeFuture` | 已完成 |
| pipeline | 已 fire `channelInactive` + `channelUnregistered` |

---

## Phase 9:关闭 EventLoopGroup

### Phase 概览

- **起点**:用户调 `group.shutdownGracefully()`。
- **终点**:所有 EL 线程退出,所有 JDK `Selector` 关闭,group 的 `terminationFuture` 完成。
- **关键动作**:
  1. `shutdown0` 把 state 翻成 `ST_SHUTTING_DOWN`,wakeup selector。
  2. EL 线程从 select 醒来,`confirmShutdown` 检查退出条件。
  3. 静默期无任务活动后,`confirmShutdown` 返回 true,主循环退出。
  4. `cleanup` 调 `ioHandler.destroy()` → `selector.close()`。
  5. group 的 `terminationListener` 等所有 child 终止,完成 `terminationFuture`。
- **与服务端差异**:无差异。

### 时序解析

#### 1. `U -> BG: shutdownGracefully()`

**执行**:
```java
// io/netty/util/concurrent/SingleThreadEventExecutor.java
@Override
public Future<?> shutdownGracefully(long quietPeriod, long timeout, TimeUnit unit) {
    ...
    shutdown0(unit.toNanos(quietPeriod), unit.toNanos(timeout), ST_SHUTTING_DOWN);   // ★ → 步骤 2
    return terminationFuture();
}
```

**触发**:用户代码 `group.shutdownGracefully()`。
**返回**:`terminationFuture`,所有 EL 终止时完成。
**副作用**:无;调 `shutdown0`。
**语义**:`quietPeriod` 是静默期(默认 2 秒) —— 这段时间内如果有任务活动,重置计时。`timeout` 是硬超时(默认 15 秒) —— 到了强制退出。返回 `terminationFuture`,用户可以 `await` 它。

#### 2. `BG -> EL: shutdown0(ST_SHUTTING_DOWN) — wakeup(selector)`

**执行**:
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

    if (ensureThreadStarted(oldState)) return;                          // 如果之前没启动,启动线程

    if (wakeup) {
        taskQueue.offer(WAKEUP_TASK);
        if (!addTaskWakesUp) {
            wakeup(inEventLoop);                                         // ★ NioIoHandler.wakeup -> selector.wakeup()
        }
    }
}
```

**触发**:`shutdownGracefully` 中。
**返回**:无。
**副作用**:
- `state` 翻成 `ST_SHUTTING_DOWN`(用 CAS,自旋直到成功)
- `gracefulShutdownQuietPeriod` / `gracefulShutdownTimeout` 设置
- `wakeup(inEventLoop)` 调到 `NioIoHandler.wakeup` → `selector.wakeup()`,让 EL 线程从 select 醒来
**语义**:与服务端完全相同。`state` 用 CAS 修改,因为可能有多个线程同时调 shutdown。`wakeup = true` 表示需要唤醒 selector —— EL 线程可能阻塞在 `selector.select(timeout)`,必须 wakeup 才能立即感知状态变化。

#### 3. `EL -> EL: confirmShutdown() == true`

**执行**:
```java
// io/netty/util/concurrent/SingleThreadEventExecutor.java
protected boolean confirmShutdown() {
    if (!isShuttingDown()) return false;
    if (!inEventLoop()) throw new IllegalStateException("must be invoked from an event loop");

    cancelScheduledTasks();                                              // 取消所有定时任务

    if (gracefulShutdownStartTime == 0) {
        gracefulShutdownStartTime = getCurrentTimeNanos();               // 记录 shutdown 开始时间
    }

    if (runAllTasks() || runShutdownHooks()) {                          // 跑剩余任务和 shutdown hook
        if (isShutdown()) return true;                                   // 硬 shutdown,直接退
        if (gracefulShutdownQuietPeriod == 0) return true;              // quietPeriod=0,直接退
        taskQueue.offer(WAKEUP_TASK);
        return false;                                                    // 有任务活动,重置静默期
    }

    final long nanoTime = getCurrentTimeNanos();

    if (isShutdown() || nanoTime - gracefulShutdownStartTime > gracefulShutdownTimeout) {
        return true;                                                     // ★ 超时,强制退出
    }

    if (nanoTime - lastExecutionTime <= gracefulShutdownQuietPeriod) {
        // 静默期内有任务活动,继续等
        taskQueue.offer(WAKEUP_TASK);
        try { Thread.sleep(100); } catch (InterruptedException e) { }
        return false;
    }

    // 静默期内无任务活动,可以退出
    return true;                                                         // ★
}
```

**触发**:主循环 `do { ... } while (!confirmShutdown() && !canSuspend())` 中。
**返回**:true 表示可以退出主循环。
**副作用**:
- 取消所有定时任务
- 跑剩余任务和 shutdown hook
- 检查静默期与超时
**语义**:`confirmShutdown` 是优雅关闭的核心:
1. **取消定时任务** —— 不再执行新的定时任务。
2. **跑剩余任务** —— 把 taskQueue 里的任务全跑完,确保不丢任务。
3. **检查静默期** —— `gracefulShutdownQuietPeriod` 内如果有任务活动(`lastExecutionTime` 被更新),重置等待。
4. **检查硬超时** —— `gracefulShutdownTimeout` 到了强制退。
返回 true 后,主循环退出,进入 `cleanup`。

#### 4. `EL -> NH: cleanup() -> ioHandler.destroy()`

**执行**:
```java
// io/netty/channel/SingleThreadIoEventLoop.java
@Override
protected final void cleanup() {
    assert inEventLoop();
    ioHandler.destroy();                                                 // ★ NioIoHandler.destroy
}
```

**触发**:主循环退出后,`SingleThreadEventExecutor` 的线程入口在 finally 中调 `cleanup`。
**返回**:无。
**副作用**:无;调 `ioHandler.destroy`。
**语义**:`cleanup` 是 `SingleThreadEventExecutor` 留给子类的清理钩子,在 EL 线程退出前调。`SingleThreadIoEventLoop` 重写它,转给 `ioHandler.destroy`。

#### 5. `NH -> JDK: selector.close()`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public void destroy() {
    try {
        selector.close();                                                // ★ JDK Selector.close()
    } catch (IOException e) {
        logger.warn("Failed to close a selector.", e);
    }
}
```

**触发**:`cleanup` 中 `ioHandler.destroy`。
**返回**:无。
**副作用**:**JDK `Selector` 已关闭**,释放所有 selector 内部资源。
**语义**:关闭 selector 是最后一步,确保所有 SelectionKey 失效、FD 释放。

#### 6. `EL --> BG: terminationFuture.setSuccess`

**执行**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java
// (构造时挂的 terminationListener)
final FutureListener<Object> terminationListener = future -> {
    if (terminatedChildren.incrementAndGet() == children.length) {
        terminationFuture.setSuccess(null);                              // ★ 所有 child 终止,完成 group 的 terminationFuture
    }
};
```

**触发**:每个 child EL 的 `terminationFuture` 完成(线程退出后由 `SingleThreadEventExecutor` 完成)。
**返回**:无。
**副作用**:`terminatedChildren` 自增,所有 child 终止时设 `terminationFuture` 成功。
**语义**:group 等所有 child 都终止后才完成自己的 `terminationFuture`。这是 group 级别的"等所有 EL 退出"。

#### 7. `BG --> U: terminationFuture done`

**说明**:`shutdownGracefully()` 返回的 `terminationFuture` 完成,用户代码继续。group 关闭后,Bootstrap 完整生命周期结束。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| 所有 EL 线程 | 已退出 |
| 所有 JDK `Selector` | 已关闭 |
| `state` | `ST_TERMINATED` |
| `terminationFuture` | 已完成 |
| Bootstrap | 完整生命周期结束 |

---

## 附:关键设计点总结

1. **EventLoop 绑定是永久的** —— channel 一旦绑定到某个 EL,后续所有操作都在该 EL 线程执行,无需同步(Phase 4 步骤 1)。
2. **IoHandle 抽象解耦** —— 4.2 引入 `IoHandle`/`IoRegistration`/`IoHandler` 三层,让 channel 不直接接触 JDK selector,支持 NIO/Epoll/IoUring 共用(Phase 4 步骤 4-9)。
3. **两步注册** —— `interestOps=0` 注册,channelActive 后再提交读 ops,避免 pipeline 未就位时收到事件(Phase 4 步骤 7 + Phase 5 步骤 7-9)。
4. **非阻塞 connect 两步走** —— `doConnect` 立即返回未连上时提交 `OP_CONNECT`,selector 报告就绪后 `finishConnect` 确认,带超时定时器与 cancel listener(Phase 5 步骤 2-5c)。
5. **selectedKeys 数组优化** —— 反射替换 JDK SelectorImpl 的 selectedKeys 字段,避免迭代器分配(Phase 0-1 步骤 6)。
6. **懒启动 EL 线程** —— `execute` 时才启动,节省资源(Phase 4 步骤 1)。
7. **attachment 解耦** —— `processSelectedKey` 通过 `k.attachment()` 拿 `DefaultNioRegistration`,不直接持有 channel,解耦 IO 策略(Phase 6 步骤 7)。
8. **wakeup 优化** —— `wakenUp` AtomicBoolean 减少 `selector.wakeup()` 调用(那是 expensive syscall)(Phase 6 步骤 4)。
9. **优雅关闭** —— `confirmShutdown` 静默期 + 硬超时,确保任务不丢(Phase 9 步骤 3)。
10. **客户端与服务端共享 Phase 4/6/7/8/9** —— 注册、读、写、关闭、shutdown 五个阶段在客户端与服务端几乎完全相同,差异只在 Phase 5(connect vs bind)与 channel 类型(`NioSocketChannel` vs `NioServerSocketChannel`)。
