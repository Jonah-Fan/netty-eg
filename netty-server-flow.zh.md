# Netty 服务端完整流程 — 按 PUML 时序逐条解析

> **版本**:Netty 4.2.15.Final
> **源码来源**:本地解压的 `netty-transport-4.2.15.Final-sources.jar` 与 `netty-common-4.2.15.Final-sources.jar`
> **配套时序图**:[`netty-server-flow.puml`](./netty-server-flow.puml)(本文档严格按其 9 个 Phase 顺序解析)
> **英文版**:[`netty-server-flow.md`](./netty-server-flow.md)

---

## 0. 文档约定

### 0.1 启动代码

假设服务端启动代码如下,后续解析均以此代码为线索:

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

### 0.2 每条时序消息的描述格式

每条消息统一按以下四段描述,无内容的段标注"无":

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
| 用户线程 | 调用 `bootstrap.bind(...)` 的主线程 |
| EL 线程 | EventLoop 线程的简称 |
| 注册 | 把 JDK `SelectableChannel` 关联到 JDK `Selector` 的动作 |
| 激活 | channel 进入 `isActive() == true` 状态 |
| 提交 ops | 调用 `key.interestOps(...)` 修改 selector 监听的事件类型 |

---

## Phase 0-1:Bootstrap 与 EventLoopGroup 构造

### Phase 概览

- **起点**:用户代码进入 `new ServerBootstrap()` 与 `new MultiThreadIoEventLoopGroup(...)`。
- **终点**:`boss` 与 `worker` 两个 `MultiThreadIoEventLoopGroup` 构造完成,各自持有 `CPU*2` 个 `SingleThreadIoEventLoop`,每个 loop 持有独立的 `NioIoHandler` 与 JDK `Selector`。
- **关键动作**:打开 JDK `Selector`,并用反射把其内部 `selectedKeys` 字段替换为 Netty 的 `SelectedSelectionKeySet`。
- **未启动**:EventLoop 工作线程尚未启动,要等到 Phase 4 的 `eventLoop.execute(...)` 才会懒启动。

### 时序解析

#### 1. `U -> SB: new ServerBootstrap()`

**执行**:
```java
// io/netty/bootstrap/ServerBootstrap.java
public ServerBootstrap() { }
```

**触发**:用户代码 `new ServerBootstrap()`。
**返回**:空的 `ServerBootstrap` 实例。
**副作用**:所有字段(`group`、`childGroup`、`childHandler`、`childOptions`、`childAttrs`)均为默认值(null 或空 Map)。
**语义**:Bootstrap 是配置收集器,本身不持有网络资源,因此空构造即可。后续 `.group()`、`.channel()`、`.childHandler()` 等链式调用逐步填充字段。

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
**语义**:`NioIoHandler.newFactory()` 返回一个 `IoHandlerFactory` —— 这是个工厂的工厂,后续每个 EventLoop 创建时都会调它的 `newHandler(executor)` 生成一个属于自己的 `NioIoHandler`。这是 4.2 引入的 IoHandler 抽象层,让同一个 EventLoop 实现可以挂不同的 IO 策略(NIO / Epoll / IoUring)。

#### 3. `loop: BG -> EL: new SingleThreadIoEventLoop(this, executor, ioHandlerFactory)` × nThreads

**执行**:
```java
// io/netty/util/concurrent/MultithreadEventExecutorGroup.java  (MultiThreadIoEventLoopGroup 的祖父类)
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

**触发**:`MultithreadEventExecutorGroup` 构造函数中的循环 `for (int i = 0; i < nThreads; i ++)`。
**返回**:每个循环返回一个 `SingleThreadIoEventLoop`,存入 `children[i]`。
**副作用**:
- `children` 数组填满 `nThreads` 个 EventLoop。
- `chooser` 设为 `DefaultEventExecutorChooserFactory.newChooser(children)`,后续 `next()` 用 round-robin 选 loop。
- 给每个 child 注册 `terminationListener`,等所有 child 都终止后才完成 group 的 `terminationFuture`(在 Phase 9 起作用)。
**语义**:`nThreads` 默认为 `CPU * 2`(`DEFAULT_EVENT_LOOP_THREADS`)。`ThreadPerTaskExecutor` 用 `DefaultThreadFactory` 创建线程,但**此刻线程并未启动** —— `ThreadPerTaskExecutor` 是每次 `execute(task)` 时才 `new Thread(task).start()`,真正的线程启动发生在 Phase 4 的 `eventLoop.execute(...)`。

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
**语义**:`executor` 后续用于在 `register` 流程中确定执行线程;`selectStrategy` 用于 Phase 6 主循环决定 select 策略;`unwrappedSelector` 是未经包装的 JDK `Selector`,所有真实的 `select`、`register` 都在它上面进行。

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
- JDK `Selector` 实例已打开。
- `sun.nio.ch.SelectorImpl` 的 `selectedKeys` 与 `publicSelectedKeys` 字段被替换为 `SelectedSelectionKeySet`(基于数组的实现,避免迭代器分配)。
- `NioIoHandler.selectedKeys` 字段指向同一个 `SelectedSelectionKeySet`,Phase 6 中 `processSelectedKeysOptimized()` 直接遍历这个数组。
**语义**:JDK `Selector.selectedKeys()` 默认返回 `HashSet`,每次迭代产生 iterator 对象,在 IO 密集场景产生大量垃圾。Netty 用数组替换它,`SelectionKey` 直接 `add` 到数组末尾,遍历时按下标访问,完后 `reset()` 重置 size —— 零迭代器分配。这是 Netty 在 NIO 层面最重要的优化之一。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `boss` / `worker` | 各持有 `CPU*2` 个 `SingleThreadIoEventLoop` |
| 每个 `SingleThreadIoEventLoop.ioHandler` | 一个 `NioIoHandler` 实例 |
| 每个 `NioIoHandler.unwrappedSelector` | 一个 JDK `Selector`,已打开 |
| 每个 `NioIoHandler.selectedKeys` | 一个 `SelectedSelectionKeySet` 数组,已替换到 JDK Selector 内部 |
| EventLoop 工作线程 | **未启动**;要等 Phase 4 的 `eventLoop.execute(...)` 触发 |
| `chooser` | round-robin,线程数为 2 的幂用 `PowerOfTwoEventExecutorChooser`,否则 `GenericEventExecutorChooser` |

---

## Phase 2-3:配置与创建 channel

### Phase 概览

- **起点**:用户代码 `.group(boss, worker)`。
- **终点**:`NioServerSocketChannel` 已创建并初始化(装入了 `ChannelInitializer`),已交给 boss group 准备注册。
- **关键动作**:
  1. 配置 ServerBootstrap 的 group、channelFactory、childHandler 等字段。
  2. `bind(port)` 触发 `doBind` → `initAndRegister`。
  3. 反射创建 `NioServerSocketChannel`,内部打开 JDK `ServerSocketChannel`,设非阻塞,存 `OP_ACCEPT`。
  4. `ServerBootstrap.init` 装 `ChannelInitializer`(等注册后才触发 `initChannel`)。

### 时序解析

#### 1. `U -> SB: .group(parent, child).channel(NioServerSocketChannel.class).childHandler(...)`

**执行**(三段链式调用):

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
    this.group = group;                                                   // ★ ServerBootstrap.group = boss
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
        this.constructor = clazz.getConstructor();                        // ★ 拿到 NioServerSocketChannel 无参构造器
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

**触发**:用户链式调用。
**返回**:`this`(支持链式)。
**副作用**:
- `AbstractBootstrap.group = boss`
- `ServerBootstrap.childGroup = worker`
- `AbstractBootstrap.channelFactory = ReflectiveChannelFactory(NioServerSocketChannel.class)`
- `ServerBootstrap.childHandler = 用户的 ChannelInitializer`
**语义**:`channel(Class)` 不直接存 class,而是先包成 `ReflectiveChannelFactory` —— 因为后续创建 channel 时只持有 `ChannelFactory` 接口,允许用户用 `channelFactory(...)` 替换为自定义工厂(比如不能用无参构造时)。`group` 设过一次后不能改,抛 `IllegalStateException` 防止用户误用。

#### 2. `U -> SB: bind(port)`

**执行**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
public ChannelFuture bind(SocketAddress localAddress) {
    validate();                                                           // ★ 校验 group/channelFactory/childHandler 已设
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

**触发**:用户代码 `b.bind(8080)`。
**返回**:`ChannelFuture`,bind 完成时设成功。
**副作用**:无;仅校验。
**语义**:`validate()` 是 fail-fast,确保关键字段已配置,避免在 `doBind` 中段才抛异常导致资源已部分创建。`childGroup` 未设时自动用 `parentGroup`,这是兼容老用法,但会打 warn。

#### 3. `SB -> AB: bind(localAddress)` → `AB -> AB: doBind(localAddress)`

**执行**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
private ChannelFuture doBind(final SocketAddress localAddress) {
    final ChannelFuture regFuture = initAndRegister();                   // ★ → Phase 2-3 步骤 4 + Phase 4
    final Channel channel = regFuture.channel();
    if (regFuture.cause() != null) {
        return regFuture;                                                 // 创建或注册失败,直接返回失败 future
    }

    if (regFuture.isDone()) {
        // 同步注册完成 —— 直接 bind
        ChannelPromise promise = channel.newPromise();
        doBind0(regFuture, channel, localAddress, promise);              // ★ → Phase 5 步骤 1
        return promise;
    } else {
        // 异步注册 —— 挂 listener 等 register 完成后再 bind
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

**触发**:`bind(localAddress)` 内部调用。
**返回**:bind 的 `ChannelFuture`。
**副作用**:无;编排注册与绑定的顺序。
**语义**:NIO 的注册通常很快(就是把任务串到 EL 线程跑 `register0`),`regFuture.isDone()` 多数情况为 true,走同步分支。异步分支用 `PendingRegistrationPromise` —— 它有 `registered()` 方法,在 listener 触发前先调一下,确保后续 `bind` 操作在已注册的 channel 上执行。

#### 4. `AB -> AB: initAndRegister()`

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
        if (channel.isRegistered()) {
            channel.close();
        } else {
            channel.unsafe().closeForcibly();
        }
    }
    return regFuture;
}
```

**触发**:`doBind` 内部。
**返回**:注册的 `ChannelFuture`。
**副作用**:三步执行(创建、init、register)。
**语义**:这是 bootstrap 流程的核心调度点。三个步骤分开是因为:
- `newChannel()` 必须在用户线程执行(反射创建)。
- `init(channel)` 在用户线程执行,装 `ChannelInitializer`,但 `initChannel` 的实际执行要等 channel 注册到 EL 后(因为 `handlerAdded` 需要 EL 来触发)。
- `register(channel)` 把 channel 交给 EL group,后续动作都在 EL 线程上跑。
异常处理:如果 `newChannel` 抛异常(比如 too many open files),`channel` 为 null,用 `FailedChannel` 占位返回失败 future;如果 `init` 抛异常,`channel` 不为 null,调 `closeForcibly` 强关。

#### 5. `AB -> SSC: channelFactory.newChannel()`

**执行**:
```java
// io/netty/channel/ReflectiveChannelFactory.java
@Override
public T newChannel() {
    try {
        return constructor.newInstance();                                 // ★ 反射调 NioServerSocketChannel()
    } catch (Throwable t) {
        throw new ChannelException("Unable to create Channel from class " + constructor.getDeclaringClass(), t);
    }
}
```

**触发**:`initAndRegister` 中 `channelFactory.newChannel()`。
**返回**:`NioServerSocketChannel` 实例。
**副作用**:无字段变化;只是创建对象。
**语义**:用反射而不是 `new NioServerSocketChannel()`,让 `AbstractBootstrap` 不依赖具体 channel 类。`newInstance()` 调用的是无参构造器,这就是为什么 `NioServerSocketChannel` 必须有 public 无参构造器(否则 `ReflectiveChannelFactory` 构造时就会抛异常)。

#### 6. `SSC -> SSC: newChannel() -> JDK ServerSocketChannel; configureBlocking(false)`

**执行**:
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
        return channel == null ? provider.openServerSocketChannel() : channel;   // ★ JDK ServerSocketChannel.open()
    } catch (IOException e) {
        throw new ChannelException("Failed to open a socket.", e);
    }
}
```

**触发**:`newChannel()` 反射调用 `NioServerSocketChannel()`。
**返回**:JDK `ServerSocketChannel` 实例(尚未 bind)。
**副作用**:打开了一个 JDK 文件描述符。
**语义**:`SelectorProviderUtil.newChannel` 会尝试用 JDK 15+ 的 `openServerSocketChannel(SocketProtocolFamily)` 方法(支持 IPv4/IPv6 指定),失败则回退到 `provider.openServerSocketChannel()`。`DEFAULT_SELECTOR_PROVIDER = SelectorProvider.provider()` 是 JVM 默认 provider,通常返回 `sun.nio.ch.WindowsSelectorProvider` (Windows) 或 `KQueueProvider`/`EPollProvider`(Mac/Linux)。

#### 7. `SSC -> AN: super(null, ch, OP_ACCEPT) — store ch, readInterestOp`

**执行**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
public NioServerSocketChannel(ServerSocketChannel channel) {
    super(null, channel, SelectionKey.OP_ACCEPT);                         // ★ 传 JDK channel + OP_ACCEPT 给父类
    config = new NioServerSocketChannelConfig(this, javaChannel().socket());
}

// io/netty/channel/nio/AbstractNioChannel.java
protected AbstractNioChannel(Channel parent, SelectableChannel ch, int readOps) {
    this(parent, ch, NioIoOps.valueOf(readOps));                          // OP_ACCEPT(16) -> NioIoOps.ACCEPT
}

protected AbstractNioChannel(Channel parent, SelectableChannel ch, NioIoOps readOps) {
    super(parent);                                                        // ★ AbstractChannel 构造,建 pipeline
    this.ch = ch;                                                        // ★ 存下 JDK ServerSocketChannel
    this.readInterestOp = ObjectUtil.checkNotNull(readOps, "readOps").value;   // ★ 存 16
    this.readOps = readOps;                                              // ★ 存 NioIoOps.ACCEPT
    try {
        ch.configureBlocking(false);                                     // ★ 必须非阻塞才能用 selector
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

**触发**:`NioServerSocketChannel(ServerSocketChannel channel)` 构造器调用 `super(null, channel, SelectionKey.OP_ACCEPT)`。
**返回**:无(构造器)。
**副作用**:
- `AbstractNioChannel.ch = JDK ServerSocketChannel`(后续 `javaChannel()` 返回它)
- `AbstractNioChannel.readInterestOp = 16`(OP_ACCEPT 的 int 值)
- `AbstractNioChannel.readOps = NioIoOps.ACCEPT`(NioIoOps 枚举版,用于 4.2 的 `registration.submit(...)`)
- JDK channel 已设为非阻塞模式
- `AbstractChannel` 父类构造器已创建 `ChannelPipeline`(`pipeline` 字段)
**语义**:**关键设计点** —— `OP_ACCEPT` 这里只是**存到字段**,没有用。真正把它写到 JDK `SelectionKey` 上是 Phase 5 的 `doBeginRead -> addAndSubmit -> key.interestOps(OP_ACCEPT)`。这是因为注册时 `interestOps=0`(Phase 4),如果一开始就监听 `OP_ACCEPT`,但 channel 还没 bind,pipeline 还没准备好,会出问题。所以 Netty 用两步:先注册(不监听),bind 完成后 channelActive 时再提交读 ops。`configureBlocking(false)` 必须在注册到 selector 之前调,否则 JDK 会抛 `IllegalBlockingModeException`。

#### 8. `AB -> SB: init(channel)` → `SB -> PL: addLast(ChannelInitializer)`

**执行**:
```java
// io/netty/bootstrap/ServerBootstrap.java
void init(Channel channel) throws Throwable {
    setChannelOptions(channel, newOptionsArray(), logger);               // 应用用户配置的 option
    setAttributes(channel, newAttributesArray());                         // 应用用户配置的 attr

    ChannelPipeline p = channel.pipeline();

    // 拍快照:把 childGroup/childHandler/childOptions/childAttrs 当前的值存为局部变量
    // 防止后续用户改了 ServerBootstrap 字段影响已发起的 bind
    final EventLoopGroup currentChildGroup = childGroup;
    final ChannelHandler currentChildHandler = childHandler;
    final Entry<ChannelOption<?>, Object>[] currentChildOptions = newOptionsArray(childOptions);
    final Entry<AttributeKey<?>, Object>[] currentChildAttrs = newAttributesArray(childAttrs);
    final Collection<ChannelInitializerExtension> extensions = getInitializerExtensions();

    p.addLast(new ChannelInitializer<Channel>() {                         // ★ 装 ChannelInitializer(挂起)
        @Override
        public void initChannel(final Channel ch) {
            final ChannelPipeline pipeline = ch.pipeline();
            ChannelHandler handler = config.handler();
            if (handler != null) {
                pipeline.addLast(handler);                                // server channel 级 handler(若有)
            }

            ch.eventLoop().execute(new Runnable() {                      // ★ 异步加 ServerBootstrapAcceptor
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

**触发**:`initAndRegister` 中 `init(channel)`。
**返回**:无。
**副作用**:
- `option` 与 `attr` 应用到 channel(通过 `setChannelOptions`、`setAttributes`)
- pipeline 中添加了一个 `ChannelInitializer` —— 但其 `initChannel` **不会立即执行**,要等到 channel 注册到 EventLoop 后,`pipeline.invokeHandlerAddedIfNeeded()` 触发 `handlerAdded` 事件,才会调 `initChannel`
**语义**:`ChannelInitializer` 是个特殊的 `ChannelInboundHandler`,它的 `handlerAdded` 回调里调 `initChannel`,然后**自我移除**。这就是为什么它必须在 channel 注册前装进去,但又能在注册后跑用户代码。`ServerBootstrapAcceptor` 用 `eventLoop().execute(...)` 排队,而不是直接 `addLast`,是为了确保:
- 它在用户 `config.handler()`(server channel 级 handler)之后才加
- 它在 `initChannel` 返回、`handlerAdded` 完成后才加,避免在 `invokeHandlerAddedIfNeeded` 链中嵌套修改 pipeline

#### 9. `AB -> BG: group().register(channel)` → `BG -> EL: chooser.next().register(channel)`

**执行**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
// 在 initAndRegister 末尾
final ChannelFuture regFuture = config().group().register(channel);

// config().group() 返回 ServerBootstrap.group,即 boss
// boss.register(channel) 链路:
//   MultiThreadIoEventLoopGroup 没有重写 register(Channel),继承自 MultithreadEventLoopGroup:
//     public ChannelFuture register(Channel channel) {
//         return next().register(channel);    // next() 用 chooser 选一个 boss loop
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
**语义**:`chooser.next()` 用 round-robin 选 boss loop。`DefaultChannelPromise(channel, this)` 把 channel 与 EventLoop 关联起来,作为注册的 future。`unsafe().register(this, promise)` 是关键调用,把 channel 绑到 EventLoop 上 —— 进入 Phase 4。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `NioServerSocketChannel.ch` | JDK `ServerSocketChannel`(已打开、非阻塞、未 bind) |
| `AbstractNioChannel.readInterestOp` | `SelectionKey.OP_ACCEPT` (16),已存字段,未使用 |
| `AbstractNioChannel.readOps` | `NioIoOps.ACCEPT`,已存字段,未使用 |
| `AbstractNioChannel.registration` | null(尚未注册) |
| `channel.pipeline()` | 含一个挂起的 `ChannelInitializer` |
| channel.eventLoop | null(尚未绑定) |

---

## Phase 4:注册到 EventLoop 与 Selector

### Phase 概览

- **起点**:`AbstractUnsafe.register(this, promise)` 被调用,channel 即将绑定到 EventLoop。
- **终点**:JDK `SelectionKey` 已创建并落到 boss selector 上,`interestOps=0`;pipeline 触发 `channelRegistered`,但 `channelActive` 未触发(因 channel 还未 bind)。
- **关键动作**:
  1. channel 绑定到 EventLoop,串到 EL 线程执行(若当前不是 EL 线程)。
  2. `register0` 调 `doRegister` 把 `AbstractNioUnsafe`(充当 `IoHandle`)交给 `IoEventLoop.register`。
  3. `NioIoHandler.register` 创建 `DefaultNioRegistration`,真正调 JDK `SelectableChannel.register(selector, 0, this)`。
  4. 注册完成后,`register0` 的 listener 触发 `invokeHandlerAddedIfNeeded`(跑 `ChannelInitializer.initChannel`)与 `fireChannelRegistered`。
- **线程切换点**:步骤 1-2 可能在用户线程执行,步骤 3 起在 EL 线程执行。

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
        promise.setFailure(
                new IllegalStateException("incompatible event loop type: " + eventLoop.getClass().getName()));
        return;
    }

    AbstractChannel.this.eventLoop = eventLoop;                           // ★ channel 永久绑定到这个 boss 线程

    // 清掉 pipeline 中 context 缓存的 executor(防止之前注册残留)
    AbstractChannelHandlerContext context = pipeline.tail;
    do {
        context.contextExecutor = null;
        context = context.prev;
    } while (context != null);

    if (eventLoop.inEventLoop()) {
        register0(promise);                                               // ★ → 步骤 3
    } else {
        try {
            eventLoop.execute(new Runnable() {
                @Override
                public void run() {
                    register0(promise);                                   // ★ 串到 EL 线程,→ 步骤 3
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

**触发**:`SingleThreadEventLoop.register(channel)` 内部 `promise.channel().unsafe().register(this, promise)`。
**返回**:无;通过 promise 异步通知。
**副作用**:
- `AbstractChannel.eventLoop = eventLoop`(永久绑定)
- 清掉 pipeline 中所有 `ChannelHandlerContext.contextExecutor`(防止之前注册残留)
**语义**:这里有两个关键设计:
1. **EventLoop 绑定是永久的** —— channel 一旦绑定到某个 EL,后续所有操作都在该 EL 线程上执行,无需同步。这是 Netty 无锁化设计的核心。
2. **线程切换点** —— 如果当前线程不是 EL 线程(常见,用户线程调 `bind`),走 `else` 分支,`eventLoop.execute(...)`。这个 `execute` 同时是 **EventLoop 线程的懒启动触发点** —— `SingleThreadEventExecutor.execute` 检查 `state == ST_NOT_STARTED`,是的话启动线程并进入 `SingleThreadIoEventLoop.run()` 主循环(详见 Phase 6 步骤 1)。如果 `execute` 抛异常(比如线程数超限),`closeForcibly` 强关 channel,fail promise。

#### 2. `AU -> AU: assign eventLoop field; if inEventLoop: register0; else: execute(register0)`

**说明**:见步骤 1 的代码与说明。**这是从用户线程切换到 EL 线程的关键点**。

#### 3. `AU -> AU: register0(promise)`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
private void register0(ChannelPromise promise) {
    // 在 execute 提交任务到真正执行之间,channel 可能已被关闭
    if (!promise.setUncancellable() || !ensureOpen(promise)) {
        return;
    }

    ChannelPromise registerPromise = newPromise();
    boolean firstRegistration = neverRegistered;
    registerPromise.addListener(future -> {
        if (future.isSuccess()) {
            neverRegistered = false;
            registered = true;

            // 必须先 invokeHandlerAddedIfNeeded,再 setSuccess,再 fire 事件
            // 因为 listener 触发时,用户可能已经在 promise 上加了 listener,
            // 那个 listener 里可能直接通过 pipeline 发事件,所以 handler 必须先就位
            pipeline.invokeHandlerAddedIfNeeded();                       // ★ → 步骤 12

            safeSetSuccess(promise);
            pipeline.fireChannelRegistered();                            // ★ 触发 channelRegistered

            if (isActive()) {                                            // 此时未 bind,isActive()=false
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
**语义**:`register0` 把"注册"和"事件触发"分开:
- `doRegister` 只做"把 channel 关联到 selector"这一件事,通过 `registerPromise` 通知完成。
- listener 在 `doRegister` 成功后跑,负责触发 pipeline 事件。
- **顺序很重要**:先 `invokeHandlerAddedIfNeeded`(让 `ChannelInitializer.initChannel` 跑,把 `ServerBootstrapAcceptor` 排队加进 pipeline),再 `safeSetSuccess(promise)`(此时用户的 listener 触发,可能用 pipeline 发事件,handler 必须已就位),最后 `fireChannelRegistered`。
- `isActive()` 此时为 false(未 bind),跳过 `fireChannelActive`。Phase 5 的 `bind` 成功后会再触发一次 `channelActive`。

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
**副作用**:
- 把 `AbstractNioUnsafe`(= `unsafe()`)作为 `IoHandle` 传给 `IoEventLoop.register`
- 挂 listener:成功后存 `registration` 字段,fail promise
**语义**:**这是 4.2 引入的 IoHandle 抽象的关键点**。`AbstractNioUnsafe` 同时实现 `NioUnsafe`(channel 的 Unsafe 视图)与 `NioIoHandle`(可注册到 IoEventLoop 的视图)。`NioIoHandle.selectableChannel()` 返回 channel 持有的 JDK `SelectableChannel`(见步骤 5)。这样 `IoEventLoop.register` 不需要直接接触 channel,只通过 `IoHandle` 接口拿 `SelectableChannel`,然后交给 `IoHandler` 处理 —— 这层抽象让同一个 `IoEventLoop` 实现可以挂不同的 IO 策略(NIO/Epoll/IoUring)。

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

    // NioIoHandle.handle —— selector 命中事件时由 NioIoHandler 回调
    @Override
    public void handle(IoRegistration registration, IoEvent event) {
        // 详见 Phase 6 步骤 8
    }
    ...
}
```

**触发**:`doRegister` 中 `((IoEventLoop) eventLoop()).register((AbstractNioUnsafe) unsafe())`。
**返回**:`Future<IoRegistration>`,注册完成时设成功。
**副作用**:无;只是把 `AbstractNioUnsafe` 作为 `IoHandle` 传给 `IoEventLoop`。
**语义**:`IoEventLoop.register(IoHandle handle)` 是 `IoEventLoop` 接口的方法,与 `EventLoopGroup.register(Channel)` 不同 —— 后者把 channel 绑到 EL,前者把任意 `IoHandle`(可能是 channel,也可能是其他 SelectableChannel)绑到 EL。`AbstractNioUnsafe` 既是 channel 的 Unsafe,又是 `NioIoHandle`,一个对象两种视图。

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
        execute(() -> registerForIo0(handle, promise));                 // 否则串到 EL 线程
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
**语义**:这一层只是 EventLoop 把任务转给 `ioHandler`,自己负责 promise 管理与计数。`IoRegistrationWrapper` 是个内部类,把 `IoRegistration` 包成 `Future` 的 result。`inEventLoop()` 检查避免线程切换 —— 从 `doRegister` 调过来时已经在 EL 线程,直接 `registerForIo0`。

#### 7. `EL -> NH: ioHandler.register(handle)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
@Override
public IoRegistration register(IoHandle handle)
        throws Exception {
    NioIoHandle nioHandle = nioHandle(handle);                          // 校验类型
    NioIoOps ops = NioIoOps.NONE;                                        // ★ 初始 interestOps = 0
    boolean selected = false;
    for (;;) {
        try {
            IoRegistration registration =
                    new DefaultNioRegistration(executor, nioHandle, ops, unwrappedSelector());   // ★ → 步骤 8-9
            handle.registered();                                         // 回调 NioIoHandle.registered
            return registration;
        } catch (CancelledKeyException e) {
            // 可能是上一次注册的 key 残留在 selector 缓存中,selectNow 强制清理后重试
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

**触发**:`registerForIo0` 中 `ioHandler.register(handle)`。
**返回**:`IoRegistration`(实际是 `DefaultNioRegistration`)。
**副作用**:
- 初始 `ops = NioIoOps.NONE`(0),不监听任何事件
- 若遇到 `CancelledKeyException`(JDK bug),`selectNow` 强制清理后重试一次
**语义**:**为什么初始 `interestOps=0`**:channel 注册到 selector 时,pipeline 还没准备好(`invokeHandlerAddedIfNeeded` 还没跑),如果此时就监听 `OP_ACCEPT`,新的连接会被接受但处理时 pipeline 可能未就位。所以 Netty 用两步:注册时不监听,等 Phase 5 的 `channelActive -> doBeginRead` 才提交 `OP_ACCEPT`。这是 4.1 与 4.2 共同的设计,只是 4.2 表达成 `registration.submit(NioIoOps)`。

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
        key.interestOps(v);                                              // ★ 修改 interestOps(Phase 5/7 用)
        return v;
    }

    @Override
    public boolean cancel() {
        if (!canceled.compareAndSet(false, true)) return false;
        key.cancel();                                                    // ★ JDK key.cancel()(Phase 8 用)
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
        handle.handle(this, NioIoOps.eventOf(ready));                    // ★ → Phase 6 步骤 8
    }
    ...
}
```

**触发**:`NioIoHandler.register` 中 `new DefaultNioRegistration(...)`。
**返回**:`DefaultNioRegistration` 实例。
**副作用**:**JDK `SelectionKey` 创建并落到 selector 上**。
- `key` 字段指向该 SelectionKey
- attachment 是 `this`(DefaultNioRegistration 自身)—— 后续 `processSelectedKey` 通过 `k.attachment()` 拿回它
**语义**:这一行是整个注册流程的最终落点。三个参数:
- `selector`:这个 boss 线程独占的 JDK `Selector`
- `initialOps.value` = 0
- `this`(attachment):DefaultNioRegistration 自身
`SelectableChannel.register` 是 JDK NIO 的标准 API,要求 channel 必须是非阻塞模式(Phase 2-3 步骤 7 已设)。返回的 `SelectionKey` 是后续修改 `interestOps`、cancel 的句柄。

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
**语义**:把 `DefaultNioRegistration` 包成 `IoRegistrationWrapper`(`IoRegistration` 的实现)作为 Future 的 result。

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
**副作用**:`AbstractNioChannel.registration = IoRegistrationWrapper(DefaultNioRegistration)`。后续 `addAndSubmit`、`removeAndSubmit`、`doDeregister` 都通过这个字段访问 registration。
**语义**:这里 `f.getNow()` 拿到 `IoRegistrationWrapper`,`cast` 成 `IoRegistration` 存到字段。`AbstractNioChannel.registration` 是 `volatile`,因为 `doDeregister`(在 EL 线程)与 `isValid` 等查询可能跨线程。

#### 12. `AU -> PL: invokeHandlerAddedIfNeeded() — triggers ChannelInitializer.initChannel`

**执行**(register0 的 listener 触发):
```java
// register0 的 listener
pipeline.invokeHandlerAddedIfNeeded();                                  // ★ 触发 handlerAdded -> ChannelInitializer.initChannel
```

```java
// io/netty/channel/ChannelInitializer.java(节选)
public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
    if (ctx.executor() == null) {
        // 还没注册到 EventLoop,initChannel 不在这里跑
        return;
    }
    initChannel(ctx.channel());                                          // ★ 真正跑用户的初始化代码
    // ...
    ctx.pipeline().remove(this);                                         // 自我移除
}
```

```java
// ServerBootstrap.init 中装的 ChannelInitializer
public void initChannel(final Channel ch) {
    final ChannelPipeline pipeline = ch.pipeline();
    ChannelHandler handler = config.handler();
    if (handler != null) {
        pipeline.addLast(handler);                                      // server channel 级 handler
    }

    ch.eventLoop().execute(new Runnable() {                             // ★ 异步加 ServerBootstrapAcceptor
        @Override
        public void run() {
            pipeline.addLast(new ServerBootstrapAcceptor(
                    ch, currentChildGroup, currentChildHandler, currentChildOptions, currentChildAttrs,
                    extensions));
        }
    });
}
```

**触发**:`register0` 的 listener 中 `invokeHandlerAddedIfNeeded`。
**返回**:无。
**副作用**:
- pipeline 中所有 handler 的 `handlerAdded` 被调;`ChannelInitializer` 此时跑 `initChannel`,然后自我移除
- `initChannel` 内部装 `config.handler()`(若有),并通过 `eventLoop().execute(...)` 排队加 `ServerBootstrapAcceptor`
**语义**:`invokeHandlerAddedIfNeeded` 是 Netty pipeline 的关键钩子 —— 在 channel 注册到 EL 之后,pipeline 中的 handler 才"激活"。`ChannelInitializer` 就是利用这个钩子:注册前装进去,注册后 `handlerAdded` 触发 `initChannel`,跑用户代码,然后自我移除(避免后续 channelRead 时它还挡在 pipeline 前面)。`ServerBootstrapAcceptor` 用 `execute` 排队是为了在 `initChannel` 返回后才加,避免在 `handlerAdded` 链中嵌套修改 pipeline。

#### 13. `AU -> PL: fireChannelRegistered()`

**执行**:
```java
// register0 的 listener
safeSetSuccess(promise);
pipeline.fireChannelRegistered();                                       // ★ 触发 channelRegistered 沿 pipeline 入站传播
```

**触发**:`register0` 的 listener 中。
**返回**:无。
**副作用**:`channelRegistered` 事件沿 pipeline 入站传播,每个 `ChannelInboundHandler` 的 `channelRegistered` 被调。
**语义**:用户 handler 可以在 `channelRegistered` 中做注册后的初始化(比如建立数据库连接、加载配置等)。注意此时 channel 还没 bind,`isActive()` 为 false。

#### 14. note: `isActive() == false`, channelActive NOT fired here

**执行**:
```java
// register0 的 listener
if (isActive()) {                                                       // 此时未 bind,isActive()=false
    if (firstRegistration) {
        pipeline.fireChannelActive();                                   // ★ 跳过(条件不满足)
    } else if (config().isAutoRead()) {
        beginRead();
    }
}
```

**说明**:`isActive()` 此时为 false(`NioServerSocketChannel.isActive()` = `isOpen() && javaChannel().socket().isBound()`,channel 未 bind)。`channelActive` 要等到 Phase 5 步骤 6 的 `AbstractUnsafe.bind` 中,bind 成功后 `isActive()` 变 true 时才触发。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| `AbstractChannel.eventLoop` | boss loop(永久绑定) |
| `AbstractNioChannel.registration` | `IoRegistrationWrapper(DefaultNioRegistration)` |
| JDK `SelectionKey` | 已创建,落在 boss selector 上,`interestOps=0` |
| `SelectionKey.attachment` | `DefaultNioRegistration` 自身 |
| `ChannelPipeline` | `ChannelInitializer` 已跑完并自我移除;`ServerBootstrapAcceptor` 已排队待加 |
| `neverRegistered` | false |
| `registered` | true |
| `isActive()` | false(未 bind) |
| EventLoop 工作线程 | 已启动,正在 `SingleThreadIoEventLoop.run()` 主循环(Phase 6) |

---

## Phase 5:bind + channelActive

### Phase 概览

- **起点**:`doBind` 中 `regFuture.isDone() == true`,调 `doBind0`。
- **终点**:server socket 已绑定 8080 端口,`SelectionKey.interestOps == OP_ACCEPT`,selector 开始监听连接。
- **关键动作**:
  1. `doBind0` 把 bind 任务串到 EL 线程。
  2. `AbstractUnsafe.bind` 调 `doBind`(JDK `ServerSocket.bind`),`isActive()` 变 true。
  3. `fireChannelActive` 沿 pipeline 传到 head,head 调 `beginRead` → `doBeginRead`。
  4. `doBeginRead` 通过 `addAndSubmit(readOps)` 把 `OP_ACCEPT` 提交给 selector。
- **线程切换点**:步骤 1 在用户线程提交任务,步骤 2 起在 EL 线程执行。

### 时序解析

#### 1. `AB -> EL: doBind0 -> execute(() -> channel.bind(localAddress, promise))`

**执行**:
```java
// io/netty/bootstrap/AbstractBootstrap.java
private static void doBind0(
        final ChannelFuture regFuture, final Channel channel,
        final SocketAddress localAddress, final ChannelPromise promise) {

    channel.eventLoop().execute(new Runnable() {                          // ★ 把 bind 任务串到 EL 线程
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

**触发**:`doBind` 中 `regFuture.isDone()` 为 true 时调 `doBind0`。
**返回**:无;通过 promise 异步通知。
**副作用**:把 `channel.bind` 任务提交到 EL 线程。
**语义**:`channel.eventLoop()` 返回 Phase 4 步骤 1 绑定的 boss loop。`execute` 把 bind 任务串到 EL 线程,确保 `doBind` 在 EL 线程执行(避免 JDK `ServerSocket.bind` 在多线程下的问题)。`CLOSE_ON_FAILURE` listener:bind 失败则自动关闭 channel。`channel.bind(...)` 沿 pipeline 出站传播(经过用户 handler 的 `bind` 方法),最终调到 `unsafe.bind`。

#### 2. `EL -> AU: unsafe().bind(localAddress, promise)`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void bind(final SocketAddress localAddress, final ChannelPromise promise) {
    assertEventLoop();                                                   // 断言在 EL 线程

    if (!promise.setUncancellable() || !ensureOpen(promise)) {
        return;
    }

    // See: https://github.com/netty/netty/issues/576
    // SO_BROADCAST 警告(此处不涉及,普通 TCP bind)
    if (Boolean.TRUE.equals(config().getOption(ChannelOption.SO_BROADCAST)) &&
        localAddress instanceof InetSocketAddress &&
        !((InetSocketAddress) localAddress).getAddress().isAnyLocalAddress() &&
        !PlatformDependent.isWindows() && !PlatformDependent.maybeSuperUser()) {
        logger.warn("A non-root user can't receive a broadcast packet ...");
    }

    boolean wasActive = isActive();                                      // ★ false(还没 bind)
    try {
        doBind(localAddress);                                            // ★ → 步骤 3
    } catch (Throwable t) {
        safeSetFailure(promise, t);
        closeIfClosed();
        return;
    }

    if (!wasActive && isActive()) {                                      // ★ bind 后变 active 了
        invokeLater(new Runnable() {
            @Override
            public void run() {
                pipeline.fireChannelActive();                            // ★ → 步骤 6
            }
        });
    }

    safeSetSuccess(promise);
}
```

**触发**:pipeline 出站传播 `bind` 到 head,head 调 `unsafe.bind`。
**返回**:无;通过 promise 异步通知。
**副作用**:
- `wasActive` 记录 bind 前的 active 状态(false)
- bind 成功后,若状态从 inactive 变 active,`invokeLater` 排队 `fireChannelActive`
**语义**:`assertEventLoop()` 确保 `bind` 在 EL 线程执行。`wasActive` 与 `isActive()` 的对比决定是否触发 `channelActive` —— 这是 channel 状态机:`inactive → active` 才触发,避免重复。`invokeLater` 而不是直接 `fireChannelActive`,是因为当前在 `bind` 调用栈中,直接 fire 可能让用户 handler 在 bind 还没完全返回时就被调;`invokeLater` 把 fire 串到 EL 队列,保证 bind 返回后再 fire。

#### 3. `AU -> SSC: doBind(localAddress) — javaChannel().bind(addr, backlog)`

**执行**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected void doBind(SocketAddress localAddress) throws Exception {
    javaChannel().bind(localAddress, config.getBacklog());               // ★ JDK ServerSocket.bind(addr, backlog)
}
```

**触发**:`AbstractUnsafe.bind` 中 `doBind(localAddress)`。
**返回**:无。
**副作用**:**JDK `ServerSocket` 已绑定 8080 端口**,开始可以接受连接(但 selector 还没监听 OP_ACCEPT)。
**语义**:`config.getBacklog()` 是用户通过 `ServerBootstrap.option(ChannelOption.SO_BACKLOG, ...)` 配置的连接队列长度,JDK `ServerSocket.bind(addr, backlog)` 的第二个参数。backlog 决定 SYN 队列 + accept 队列的总长度。

#### 4. `AU -> PL: fireChannelBound()`

**说明**:`AbstractUnsafe.bind` 中实际没有显式 `fireChannelBound`(在 4.x 中 `channelBound` 事件已合并到 outbound `bind` 操作的返回中)。这一步在 puml 中表示"bind 已完成"的语义点。

#### 5. `AU -> AU: wasActive=false -> isActive()=true`

**执行**:
```java
// NioServerSocketChannel.isActive()
@Override
public boolean isActive() {
    // As java.nio.ServerSocketChannel.isBound() will continue to return true even after the channel was closed
    // we will also need to check if it is open.
    return isOpen() && javaChannel().socket().isBound();                // ★ bind 后返回 true
}
```

**说明**:bind 成功后,`isOpen()` 为 true,`isBound()` 为 true,`isActive()` 返回 true。

#### 6. `AU -> PL: fireChannelActive()`

**执行**:
```java
// AbstractUnsafe.bind
if (!wasActive && isActive()) {
    invokeLater(new Runnable() {
        @Override
        public void run() {
            pipeline.fireChannelActive();                                // ★ 沿 pipeline 入站传播
        }
    });
}
```

**触发**:`AbstractUnsafe.bind` 中 `wasActive != isActive()`。
**返回**:无。
**副作用**:`channelActive` 事件沿 pipeline 入站传播,每个 `ChannelInboundHandler` 的 `channelActive` 被调。
**语义**:`channelActive` 是 channel 状态机的关键事件 —— 表示 channel 已完全就绪,可以开始 IO。pipeline 的 head context 收到 `channelActive` 后,会调 `channel.beginRead()`(下一步),触发读 ops 提交。

#### 7. `PL -> AU: head.channelActive -> beginRead()`

**执行**:
```java
// io/netty/channel/AbstractChannel.java — AbstractUnsafe
@Override
public final void beginRead() {
    assertEventLoop();

    try {
        doBeginRead();                                                   // ★ → 步骤 8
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

**触发**:head context 在 `channelActive` 中调 `channel.beginRead()`。
**返回**:无。
**副作用**:无;只是调用 `doBeginRead`。
**语义**:head context 是 pipeline 的"系统" handler,它在 `channelActive` 时自动调 `beginRead`,让 channel 开始监听读事件。这样用户不需要在每个 handler 的 `channelActive` 里手动调 `read()`。`autoRead` 默认 true,所以总是自动开始读。

#### 8. `AU -> AN: doBeginRead()`

**执行**:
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

    addAndSubmit(readOps);                                                // ★ 提交 OP_ACCEPT
}
```

**触发**:`AbstractUnsafe.beginRead` 中 `doBeginRead`。
**返回**:无。
**副作用**:`readPending = true`,标记有未完成的读。
**语义**:`readOps` 是 `AbstractNioChannel` 构造时存的 `NioIoOps.ACCEPT`(见 Phase 2-3 步骤 7)。`addAndSubmit` 把它提交给 registration,让 selector 监听 `OP_ACCEPT`。如果 `registration` 无效(channel 已关闭),直接返回。

#### 9. `AN -> NH: registration.submit(OP_ACCEPT) — addAndSubmit(readOps)`

**执行**:
```java
// io/netty/channel/nio/AbstractNioChannel.java
protected void addAndSubmit(NioIoOps addOps) {
    int interestOps = selectionKey().interestOps();                       // 当前是 0
    if (!addOps.isIncludedIn(interestOps)) {
        try {
            registration().submit(NioIoOps.valueOf(interestOps).with(addOps));   // 0 | OP_ACCEPT = OP_ACCEPT
        } catch (Exception e) {
            throw new ChannelException(e);
        }
    }
}
```

**触发**:`doBeginRead` 中 `addAndSubmit(readOps)`。
**返回**:无。
**副作用**:无字段变化;计算新的 ops 并提交给 registration。
**语义**:`selectionKey().interestOps()` 返回当前 ops(此时为 0)。`addOps.isIncludedIn(interestOps)` 检查是否已包含(避免重复 submit)。`NioIoOps.valueOf(interestOps).with(addOps)` 计算新 ops = `0 | OP_ACCEPT = OP_ACCEPT`。然后 `registration().submit(...)` 调到 `DefaultNioRegistration.submit`。

#### 10. `NH -> JDK: key.interestOps(OP_ACCEPT)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — DefaultNioRegistration
@Override
public long submit(IoOps ops) {
    if (!isValid()) return -1;
    int v = cast(ops).value;
    key.interestOps(v);                                                  // ★ JDK key.interestOps(OP_ACCEPT)
    return v;
}
```

**触发**:`addAndSubmit` 中 `registration().submit(...)`。
**返回**:新的 ops 值(`OP_ACCEPT` = 16)。
**副作用**:**JDK `SelectionKey.interestOps = OP_ACCEPT`**,selector 开始监听 accept 事件。
**语义**:`cast(ops).value` 把 `NioIoOps` 转回 int(JDK API 用 int 表示 interestOps)。`key.interestOps(v)` 是 JDK NIO 的标准 API,修改 selector 监听的事件类型。从这一刻起,selector 在 select 时如果检测到 OP_ACCEPT 就绪,就会把这个 key 加到 selectedKeys 中,Phase 6 的 `processSelectedKeys` 会处理它。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| JDK `ServerSocket` | 已 bind 8080 端口,backlog 已设 |
| `isActive()` | true |
| JDK `SelectionKey.interestOps` | `OP_ACCEPT` (16) |
| `readPending` | true |
| pipeline 状态 | 已 fire `channelActive`,所有 handler 已就位 |
| 用户代码 | `b.bind(8080).sync()` 返回;`f.channel().closeFuture().sync()` 阻塞等待关闭 |

---

## Phase 6:Accept 循环

### Phase 概览

- **起点**:EventLoop 线程进入主循环 `SingleThreadIoEventLoop.run()`。
- **终点**:selector 命中 `OP_ACCEPT`,accept 出 `NioSocketChannel`,通过 `ServerBootstrapAcceptor` 注册到 worker。
- **关键动作**:
  1. `SingleThreadIoEventLoop.run` 循环跑 `runIo` + `runAllTasks`。
  2. `NioIoHandler.run` 用 `selectStrategy` 决定 select 策略,调 `selector.select(timeout)`。
  3. `processSelectedKeys` 遍历就绪 key,对每个调 `processSelectedKey`。
  4. `processSelectedKey` 通过 attachment 拿到 `DefaultNioRegistration`,调 `handle(readyOps)`。
  5. `DefaultNioRegistration.handle` 调 `AbstractNioUnsafe.handle`,按 ops 分发到 `read()`。
  6. `NioMessageUnsafe.read` 循环 accept,把 `NioSocketChannel` 通过 `fireChannelRead` 传给 `ServerBootstrapAcceptor`。
  7. `ServerBootstrapAcceptor.channelRead` 把 child 注册到 worker(重放 Phase 4 链路)。

### 时序解析

#### 1. note: EventLoop enters main loop — `SingleThreadIoEventLoop.run()`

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
            ioHandler.prepareToDestroy();                                // 关闭前清理
        }
        // 跑队列任务,最多 maxTaskProcessingQuantumNs(默认 1 秒)
        runAllTasks(maxTaskProcessingQuantumNs);                         // ★ 跑普通任务(比如加 ServerBootstrapAcceptor)
    } while (!confirmShutdown() && !canSuspend());                       // ★ 退出条件
}
```

**触发**:EventLoop 线程启动后进入(Phase 4 步骤 1 的 `execute` 触发懒启动)。
**返回**:无;线程运行直到 `confirmShutdown()` 返回 true 或 `canSuspend()` 返回 true。
**副作用**:无字段变化;循环执行 IO 与任务。
**语义**:这是 Netty 的"事件循环"模式 —— IO 与任务交替执行。`runIo` 处理 selector 就绪事件(可能产生新任务,如 accept 出新 channel 后 `fireChannelRead` 触发的用户代码),`runAllTasks` 跑队列中的普通任务(比如 `eventLoop.execute(...)` 提交的)。`maxTaskProcessingQuantumNs` 限制每次任务执行时间,防止 IO 饥饿。`canSuspend()` 在 4.2 中检查 `numRegistrations == 0`,即没有 channel 注册时可以挂起线程节省 CPU。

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
**语义**:`context` 是 `IoHandlerContext`,在 `SingleThreadIoEventLoop` 构造时创建,提供 `canBlock()`(是否有任务/定时任务)、`delayNanos()`(下一个定时任务的延迟)等信息给 ioHandler 决定 select 策略。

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
                    select(context, wakenUp.getAndSet(false));            // ★ → 步骤 4b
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
**语义**:`selectStrategy.calculateStrategy` 根据 `selectNowSupplier`(一个 `IntSupplier`,调 `selectNow()` 返回就绪 key 数)与 `!context.canBlock()`(是否有任务待跑)决定策略:
- `CONTINUE`:不阻塞,直接返回(IO 没事件、任务也没,空转)
- `BUSY_WAIT`:NIO 不支持,fall through 到 SELECT
- `SELECT`:调 `select(context, oldWakenUp)` 阻塞等待
`wakenUp` 是 `AtomicBoolean`,用于减少 `selector.wakeup()` 调用(那是 expensive 的 syscall)。如果 `wakenUp.get()` 为 true(有人请求 wakeup),再调一次 `selector.wakeup()` 防止 race condition 导致 select 阻塞。

#### 4b. `select(context, oldWakenUp)` 内部细节

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java — select()
private void select(IoHandlerContext runner, boolean oldWakenUp) throws IOException {
    Selector selector = this.selector;
    try {
        int selectCnt = 0;
        long currentTimeNanos = System.nanoTime();
        final long delayNanos = runner.delayNanos(currentTimeNanos);     // 下一个定时任务的延迟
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
                        selector.selectNow();                            // 已过 deadline,selectNow 取出就绪 key
                        selectCnt = 1;
                    }
                    break;
                }
                timeoutMillis = millisBeforeDeadline;
            } else {
                timeoutMillis = 0;                                       // 阻塞无 deadline
            }

            // 如果有任务待跑,selectNow 而不阻塞
            if (!runner.canBlock() && wakenUp.compareAndSet(false, true)) {
                selector.selectNow();
                selectCnt = 1;
                break;
            }

            int selectedKeys = selector.select(timeoutMillis);            // ★ JDK Selector.select(timeout)
            selectCnt++;

            // 如果有就绪 key、被 wakeup、或有任务,退出
            if (selectedKeys != 0 || oldWakenUp || wakenUp.get() || !runner.canBlock()) {
                break;
            }
            // 此处省略空轮询 bug 检测(rebuildSelector)
            ...
        }
        ...
    } catch (...) { ... }
}
```

**说明**:`select` 是 Netty 内部最复杂的方法之一,处理:
- 定时任务的 deadline(到点 selectNow)
- 有任务时 selectNow 而不阻塞
- selector 空轮询 bug 检测(连续 N 次没事件但 select 返回,重建 selector)
这里我们关注的是它最终调 `selector.select(timeoutMillis)` —— JDK NIO 的标准 API,阻塞最多 timeoutMillis 毫秒,等待至少一个 channel 就绪。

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
            selectedKeys.reset(i + 1);                                   // 清掉剩余
            selectAgain();                                               // 重新 select
            i = -1;
        }
    }
    return handled;
}
```

**触发**:`NioIoHandler.run` 中 `processSelectedKeys()`。
**返回**:处理的 key 数。
**副作用**:遍历 `selectedKeys.keys` 数组,对每个 key 调 `processSelectedKey`。`needsToSelectAgain` 为 true 时(cancel 太多 key 后)重新 select。
**语义**:`selectedKeys.size` 是就绪 key 的数量。`keys[i] = null` 帮 GC,因为 key 数组是复用的(Phase 0-1 替换的 `SelectedSelectionKeySet`),不 null 的话会持有已处理 key 的引用。`needsToSelectAgain` 在 `DefaultNioRegistration.cancel` 中累计 cancelledKeys 超过 `CLEANUP_INTERVAL` 时设为 true,强制重新 select 清理 selector 内部缓存。

#### 7. `NH -> NH: processSelectedKey(k) — registration.handle(readyOps)`

**执行**:
```java
// io/netty/channel/nio/NioIoHandler.java
private void processSelectedKey(SelectionKey k) {
    final DefaultNioRegistration registration = (DefaultNioRegistration) k.attachment();   // ★ Phase 4 步骤 9 存的 attachment
    if (!registration.isValid()) {
        try {
            registration.handle.close();                                // 无效则关闭
        } catch (Exception e) {
            logger.debug("Exception during closing " + registration.handle, e);
        }
        return;
    }
    registration.handle(k.readyOps());                                  // ★ → 步骤 8
}
```

**触发**:`processSelectedKeysOptimized` 中。
**返回**:无。
**副作用**:无;取 attachment 调 `handle`。
**语义**:**这是 Netty 解耦 channel 与 IO 策略的关键点**。JDK 的 `SelectionKey` attachment 是 Phase 4 步骤 9 存的 `DefaultNioRegistration` 自身。Netty 不直接持有 channel 引用,而是通过 registration → handle → AbstractNioUnsafe → AbstractNioChannel 这条链路间接访问。这让 4.2 能用同一套 `processSelectedKey` 代码处理 NIO/Epoll/IoUring。

#### 8. `NH -> NAU: AbstractNioUnsafe.handle(registration, event)`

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

        // 1. 先处理 CONNECT(客户端 connect 完成,server 不涉及)
        if (nioReadyOps.contains(NioIoOps.CONNECT)) {
            removeAndSubmit(NioIoOps.CONNECT);                           // 摘掉 OP_CONNECT
            unsafe().finishConnect();
        }

        // 2. 再处理 WRITE(可写,server 在 Phase 7 用)
        if (nioReadyOps.contains(NioIoOps.WRITE)) {
            forceFlush();                                                // 强制 flush 队列中的数据
        }

        // 3. 最后处理 READ_AND_ACCEPT(可读 / 可 accept)
        if (nioReadyOps.contains(NioIoOps.READ_AND_ACCEPT) || nioReadyOps.equals(NioIoOps.NONE)) {
            read();                                                     // ★ server: NioMessageUnsafe.read → 步骤 9
        }                                                               //   child:  NioByteUnsafe.read (Phase 7)
    } catch (CancelledKeyException ignored) {
        close(voidPromise());
    }
}
```

**触发**:`DefaultNioRegistration.handle` 中 `handle.handle(...)`。
**返回**:无。
**副作用**:无;按 readyOps 分发。
**语义**:**这是 selector 事件到 channel 动作的核心分发点**。三个分支:
- `CONNECT`:客户端 connect 完成(Phase 4 时设的 OP_CONNECT),调 `finishConnect`
- `WRITE`:socket 可写(Phase 7 的 `setOpWrite` 触发),调 `forceFlush` 把 `ChannelOutboundBuffer` 中的数据写出去
- `READ_AND_ACCEPT`:可读或可 accept,调 `read()` —— 对 server channel 是 `NioMessageUnsafe.read`(accept),对 child channel 是 `NioByteUnsafe.read`(读字节)
顺序很重要:先 CONNECT(确保连接建立),再 WRITE(可能腾出缓冲),最后 READ(可能产生新数据需要写)。`NioIoOps.READ_AND_ACCEPT` 是 `READ | ACCEPT` 的复合掩码,所以同一段代码处理 server 的 OP_ACCEPT 和 child 的 OP_READ。`CancelledKeyException` 捕获:如果 key 在处理过程中被取消(比如另一个线程关了 channel),关闭 channel。

#### 9. `alt readyOps & ACCEPT: NAU -> NAU: NioMessageUnsafe.read()`

**执行**:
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
                    int localRead = doReadMessages(readBuf);            // ★ → 步骤 10
                    if (localRead == 0) {
                        break;                                            // 没连接可 accept,退出循环
                    }
                    if (localRead < 0) {
                        closed = true;                                    // EOF,关闭
                        break;
                    }

                    allocHandle.incMessagesRead(localRead);
                } while (continueReading(allocHandle));                  // 根据 allocHandle 决定是否继续
            } catch (Throwable t) {
                exception = t;
            }

            int size = readBuf.size();
            for (int i = 0; i < size; i ++) {
                readPending = false;
                pipeline.fireChannelRead(readBuf.get(i));                // ★ → 步骤 12
            }
            readBuf.clear();
            allocHandle.readComplete();
            pipeline.fireChannelReadComplete();                          // 通知读完成

            if (exception != null) {
                closed = closeOnReadError(exception);
                pipeline.fireExceptionCaught(exception);
            }

            if (closed) {
                inputShutdown = true;
                if (isOpen()) close(voidPromise());
            }
        } finally {
            // 如果 autoRead 关闭且没有 pending read,摘掉 OP_ACCEPT
            if (!readPending && !config.isAutoRead()) {
                removeReadOp();
            }
        }
    }
}
```

**触发**:`AbstractNioUnsafe.handle` 中 `read()`。
**返回**:无。
**副作用**:
- `readBuf` 累积 accept 出来的 `NioSocketChannel`
- 每个 child 通过 `fireChannelRead` 传给 pipeline
- 最后 `fireChannelReadComplete`
**语义**:**这是 server channel 的"读"—— 实际是 accept**。循环调 `doReadMessages` accept 新连接,直到:
- 返回 0(没新连接)
- 返回负数(EOF,channel 关闭)
- `allocHandle.continueReading()` 返回 false(读配额用完)
`allocHandle` 是 `RecvByteBufAllocator` 的句柄,控制每次 read 循环的次数(默认 `MessageMaxMessagesPerRead`,16)。`readBuf` 临时存 accept 出来的 channel,batch 完后一次性 fire 给 pipeline(避免每个 accept 都触发一次 fire,减少 pipeline 调度开销)。

#### 10. `loop accept batch: NAU -> SSC: doReadMessages(readBuf) — javaChannel().accept()`

**执行**:
```java
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected int doReadMessages(List<Object> buf) throws Exception {
    SocketChannel ch = SocketUtils.accept(javaChannel());                // ★ JDK ServerSocket.accept()
    try {
        if (ch != null) {
            buf.add(new NioSocketChannel(this, ch));                     // ★ 包装成 Netty NioSocketChannel
            return 1;
        }
    } catch (Throwable t) {
        logger.warn("Failed to create a new channel from an accepted socket.", t);
        try { ch.close(); } catch (Throwable t2) { ... }
    }
    return 0;
}
```

**触发**:`NioMessageUnsafe.read` 中 `doReadMessages(readBuf)`。
**返回**:1(accept 成功)、0(没新连接)、负数(EOF)。
**副作用**:**JDK `SocketChannel` 已 accept 出来**,包装成 `NioSocketChannel` 加入 `readBuf`。
**语义**:`SocketUtils.accept` 是个工具方法,调 `JDK ServerSocketChannel.accept()`。JDK 的 accept 在非阻塞模式下,如果没有新连接,立即返回 null(不阻塞)。返回非 null 时,创建 `NioSocketChannel(this, ch)` —— `this` 是 server channel(作为 parent),`ch` 是 JDK `SocketChannel`。`NioSocketChannel` 构造器与 `NioServerSocketChannel` 类似:把 JDK channel 存到 `AbstractNioChannel.ch`,`readInterestOp = OP_READ`,`configureBlocking(false)`。

#### 11. `SSC --> NAU: SocketChannel -> new NioSocketChannel(this, ch)`

**说明**:见步骤 10。`NioSocketChannel` 创建后,其 `eventLoop` 字段为 null(尚未注册到 worker),`registration` 字段为 null,`readInterestOp = OP_READ`。

#### 12. `NAU -> PL: fireChannelRead(child) x N`

**执行**:
```java
// NioMessageUnsafe.read
int size = readBuf.size();
for (int i = 0; i < size; i ++) {
    readPending = false;
    pipeline.fireChannelRead(readBuf.get(i));                            // ★ 沿 pipeline 入站传播
}
```

**触发**:`NioMessageUnsafe.read` 中循环 accept 完成后。
**返回**:无。
**副作用**:`channelRead` 事件沿 pipeline 入站传播,每个 `ChannelInboundHandler` 的 `channelRead` 被调,参数是 `NioSocketChannel` 实例。
**语义**:每个 accept 出来的 `NioSocketChannel` 作为 `channelRead` 事件的消息传给 pipeline。注意:这里"消息"不是字节,而是 channel 对象 —— server pipeline 的 handler 处理的是 channel,不是数据。pipeline 末端的 `ServerBootstrapAcceptor` 接收它(下一步)。

#### 13. `PL -> SBA: ServerBootstrapAcceptor.channelRead(ctx, child)`

**执行**:
```java
// io/netty/bootstrap/ServerBootstrap.java — ServerBootstrapAcceptor
@Override
@SuppressWarnings("unchecked")
public void channelRead(ChannelHandlerContext ctx, Object msg) {
    final Channel child = (Channel) msg;

    child.pipeline().addLast(childHandler);                              // ★ 装业务 handler(ChannelInitializer)

    try {
        setChannelOptions(child, childOptions, logger);                 // 应用 childOption
    } catch (Throwable cause) {
        forceClose(child, cause);
        return;
    }
    setAttributes(child, childAttrs);                                     // 应用 childAttr

    if (!extensions.isEmpty()) {
        for (ChannelInitializerExtension extension : extensions) {
            try {
                extension.postInitializeServerChildChannel(child);
            } catch (Exception e) { ... }
        }
    }

    try {
        childGroup.register(child).addListener(future -> {              // ★ → 步骤 15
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

**触发**:pipeline 入站传播 `channelRead` 到 `ServerBootstrapAcceptor`。
**返回**:无。
**副作用**:
- child pipeline 装 `childHandler`(用户的 `ChannelInitializer`)
- 应用 `childOption`、`childAttr`
- 把 child 注册到 `childGroup`(worker)
**语义**:**这是 server 把 accepted channel 转交给 worker 的关键点**。`ServerBootstrapAcceptor` 是 server pipeline 的末端 handler,接收 server channel `channelRead` 出来的 child channel。它做三件事:
1. 装 child handler(用户的 `ChannelInitializer`,会在 child 注册后跑)
2. 应用 child option/attr(从 `ServerBootstrap` 配置拍快照过来)
3. 注册到 `childGroup`(worker)
注册失败则 `forceClose`(强关,因为已经 accept 出来不关会泄漏 FD)。

#### 14. `SBA -> SC: child.pipeline().addLast(childHandler)`

**说明**:见步骤 13。`childHandler` 是用户在 `ServerBootstrap.childHandler(...)` 中配置的 `ChannelInitializer`,它装入 child pipeline 后,会等 child 注册到 worker EL 后触发 `initChannel`。

#### 15. `SBA -> CG: childGroup.register(child)`

**执行**:
```java
// ServerBootstrapAcceptor.channelRead 中
childGroup.register(child).addListener(future -> {
    if (!future.isSuccess()) {
        forceClose(child, future.cause());
    }
});
```

**触发**:`ServerBootstrapAcceptor.channelRead` 中。
**返回**:`ChannelFuture`,注册完成时设成功。
**副作用**:把 child channel 交给 worker group。
**语义**:`childGroup.register(child)` 与 Phase 4 步骤 9 的 `boss.register(channel)` 是同一个方法 —— `SingleThreadEventLoop.register(Channel)` → `unsafe.register(this, promise)` → `register0` → `doRegister` → `NioIoHandler.register` → `DefaultNioRegistration`。**整条 Phase 4 链路在 worker 上重放**:
- child 绑定到一个 worker EL
- 创建 JDK `SelectionKey`(`interestOps=0`)
- `invokeHandlerAddedIfNeeded` 触发 child 的 `ChannelInitializer.initChannel`,装业务 handler
- `fireChannelRegistered`
- `isActive()` 为 true(child 已连接) → `fireChannelActive` → `doBeginRead` → 提交 `OP_READ` 到 worker selector

#### 16. `CG -> CEL: chooser.next().register(child)`

**说明**:`childGroup.next()` 用 round-robin 选一个 worker EL。后续链路见步骤 15 的语义。

#### 17. note: child channel walks the same register chain

**说明**:child channel 走 Phase 4 的完整链路,差别只在:
- EventLoop 是 worker(不是 boss)
- channel 是 `NioSocketChannel`(不是 `NioServerSocketChannel`)
- `readInterestOp = OP_READ`(不是 `OP_ACCEPT`)
注册完成后,worker selector 监听 `OP_READ`,业务读写进入 Phase 7。

#### 18. `NAU -> PL: fireChannelReadComplete()`

**执行**:
```java
// NioMessageUnsafe.read 末尾
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // ★ 触发 channelReadComplete
```

**触发**:`NioMessageUnsafe.read` 末尾。
**返回**:无。
**副作用**:`channelReadComplete` 事件沿 pipeline 传播,每个 handler 的 `channelReadComplete` 被调。
**语义**:`channelReadComplete` 表示"这一批 read 结束"。用户 handler 可以在此时做批量处理(比如 flush 累积的响应)。`allocHandle.readComplete()` 重置 allocHandle 状态(读计数器等)。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| server `SelectionKey.interestOps` | `OP_ACCEPT`(持续监听) |
| accepted child channels | 已注册到 worker,worker selector 监听 `OP_READ` |
| `ServerBootstrapAcceptor` | 已在 server pipeline 中(由 Phase 4 步骤 12 的 `execute` 排队加入) |
| worker EL 线程 | 已启动,主循环跑 `SingleThreadIoEventLoop.run()` |

---

## Phase 7:子 channel 上的业务读写

### Phase 概览

- **起点**:client 发数据,worker selector 命中 `OP_READ`。
- **终点**:字节通过 `fireChannelRead` 传给业务 handler,业务处理后再 `writeAndFlush` 回响应。
- **关键动作**:
  1. `NioByteUnsafe.read` 循环读字节到 `ByteBuf`。
  2. 每个 `ByteBuf` 通过 `fireChannelRead` 传给 pipeline。
  3. 业务 handler 处理后调 `ctx.writeAndFlush(msg)`。
  4. `doWrite` 把消息写到 JDK `SocketChannel`,缓冲满时设 `OP_WRITE`。
  5. 下次 select 命中 `OP_WRITE` → `forceFlush` 重试。

### 时序解析

#### 1. note: selector hits OP_READ on worker thread

**说明**:worker EL 跑的是 Phase 6 同样的主循环(`SingleThreadIoEventLoop.run`),只是 channel 是 child,readyOps 是 `OP_READ`。

#### 2. `CEL -> NH: ioHandler.run -> processSelectedKey`

**说明**:同 Phase 6 步骤 4-7,只是 EventLoop 是 worker,channel 是 child。最终调到 `AbstractNioUnsafe.handle`。

#### 3. `NH -> NAU: AbstractNioUnsafe.handle — NioByteUnsafe.read`

**执行**:`AbstractNioUnsafe.handle` 中 `readyOps` 包含 `OP_READ`(属于 `READ_AND_ACCEPT`),走 `read()` 分支。对 child channel,`read()` 是 `NioByteUnsafe.read`:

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
            allocHandle.lastBytesRead(doReadBytes(byteBuf));             // ★ → 步骤 4,JDK SocketChannel.read
            if (allocHandle.lastBytesRead() <= 0) {
                // 没读到数据,释放 buffer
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
            pipeline.fireChannelRead(byteBuf);                          // ★ → 步骤 5
            byteBuf = null;                                              // 防止 finally 中重复 release
        } while (allocHandle.continueReading());

        allocHandle.readComplete();
        pipeline.fireChannelReadComplete();                             // → 步骤 7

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
**语义**:与 `NioMessageUnsafe.read`(Phase 6 步骤 9)的差别:
- `NioMessageUnsafe.read` 读的是"消息"(server 是 channel),用 `doReadMessages`
- `NioByteUnsafe.read` 读的是"字节",用 `doReadBytes`,把字节塞进 `ByteBuf`
循环读直到 `allocHandle.continueReading()` 返回 false(读配额用完或 buffer 满)。`allocHandle` 是 `AdaptiveRecvByteBufAllocator` 的句柄,会根据上次读的字节数动态调整下次分配的 buffer 大小(避免浪费或频繁扩容)。`byteBuf = null` 在 fire 后很重要 —— 防止 finally 中 `byteBuf.release()` 重复释放(因为 buffer 已传给用户 handler,所有权转移)。

#### 4. `loop read batch: NAU -> SC: doReadBytes(byteBuf) — javaChannel().read(byteBuf)`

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

#### 5. `NAU -> PL: fireChannelRead(byteBuf)`

**执行**:
```java
// NioByteUnsafe.read 中
pipeline.fireChannelRead(byteBuf);                                      // ★ 沿 pipeline 入站传播
```

**触发**:`NioByteUnsafe.read` 中每次读到数据后。
**返回**:无。
**副作用**:`channelRead` 事件沿 pipeline 入站传播,业务 handler 的 `channelRead` 被调。
**语义**:**这是业务 handler 接收数据的入口**。用户在 `channelRead(byteBuf)` 中处理字节(比如解码、业务逻辑、生成响应)。`ByteBuf` 的所有权转给用户 handler —— 用户必须释放(`ReferenceCountUtil.release`),或者传给下游 handler(通过 `ctx.fireChannelRead`)。如果用户不释放会内存泄漏,Netty 用 `ResourceLeakDetector` 检测。

#### 6. `PL -> U: business handler.channelRead(msg)`

**说明**:业务 handler 在 `channelRead` 中处理字节。典型模式:
- `ByteToMessageDecoder` 把字节解码成 POJO
- `SimpleChannelInboundHandler` 处理 POJO
- 处理完后调 `ctx.writeAndFlush(response)` 发响应

#### 7. `NAU -> PL: fireChannelReadComplete()`

**执行**:
```java
// NioByteUnsafe.read 末尾
allocHandle.readComplete();
pipeline.fireChannelReadComplete();                                     // ★ 触发 channelReadComplete
```

**触发**:`NioByteUnsafe.read` 末尾。
**返回**:无。
**副作用**:`channelReadComplete` 事件沿 pipeline 传播。
**语义**:表示"这一批 read 结束"。用户可以在此时做批量处理,比如 `flush` 累积的响应。典型用法:`MessageToMessageDecoder` 在 `channelReadComplete` 中 flush。

#### 8. `U -> PL: ctx.writeAndFlush(msg)`

**说明**:业务 handler 调 `ctx.writeAndFlush(msg)` 发响应。消息沿 pipeline **出站**传播,经过编码器(如 `MessageToByteEncoder` 把 POJO 编码成 ByteBuf),最终调到 `unsafe.write` 把消息加入 `ChannelOutboundBuffer`,然后 `unsafe.flush` 触发实际写。

#### 9. `PL -> SC: AbstractNioByteChannel.doWrite(outboundBuffer) — javaChannel().write(...)`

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
                Integer.MAX_VALUE : doWriteInternal(in, msg);            // ★ → 步骤 9b
    } while (msgCount > 0);
    in.progress(msgCount);

    if (msgCount > 0) {
        // 没写完,设 OP_WRITE
        incompleteWrite(msgCount < 0);                                   // ★ → 步骤 10
    }
}

// 步骤 9b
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
        setOpWrite();                                                    // → 步骤 10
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
**语义**:`writeSpinCount` 限制单次写循环次数,防止一个 channel 写太多饿死其他 channel。`doWriteBytes` 调 `JDK SocketChannel.write(ByteBuffer)`。如果返回 0(socket 缓冲满),`doWriteInternal` 返回 0 → `msgCount` 不增 → 循环退出 → `incompleteWrite(true)` → `setOpWrite()` 提交 `OP_WRITE`。

#### 10. `alt write buffer full: SC -> NH: addAndSubmit(WRITE) — key.interestOps |= OP_WRITE`

**执行**:见步骤 9 的 `setOpWrite` → `addAndSubmit(NioIoOps.WRITE)`,与 Phase 5 步骤 9 同一机制(走 `registration.submit` → `key.interestOps`)。差别是这次提交的是 `OP_WRITE`(8),不是 `OP_ACCEPT`。

#### 11. note: next select hits WRITE -> forceFlush

**说明**:下次 worker selector 命中 `OP_WRITE`,回到 `AbstractNioUnsafe.handle`(Phase 6 步骤 8),这次 `nioReadyOps.contains(NioIoOps.WRITE)` 为 true,调 `forceFlush()`:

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
| child `SelectionKey.interestOps` | `OP_READ`(正常),或 `OP_READ \| OP_WRITE`(缓冲满时) |
| `ChannelOutboundBuffer` | 写完后空,写不完时有未发送的消息 |
| 业务流量 | 持续读写,直到 channel 关闭 |

---

## Phase 8:关闭 channel

### Phase 概览

- **起点**:用户或业务 handler调 `channel.close()` 或 `ctx.close()`。
- **终点**:JDK channel 关闭,`SelectionKey` 取消,pipeline fire `channelInactive` + `channelUnregistered`。
- **关键动作**:
  1. `AbstractUnsafe.close` 标记 `closeInitiated`,置 `outboundBuffer = null` 禁止后续写。
  2. `doClose0` 调 `doClose`(`NioServerSocketChannel.doClose` 或 `NioSocketChannel.doClose`),关闭 JDK channel。
  3. `fireChannelInactiveAndDeregister` → `deregister` → `doDeregister`。
  4. `doDeregister` 调 `registration.cancel()` → `key.cancel()`。
  5. pipeline fire `channelInactive` + `channelUnregistered`。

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
**语义**:`StacklessClosedChannelException` 是 Netty 的"无栈"异常,只记录类名不记录栈,减少开销(因为 close 异常很常见,每次都填栈太贵)。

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
**语义**:**幂等设计** —— `closeInitiated` 防止重复关闭,二次调用直接挂 listener 等首次 close 完成。`outboundBuffer = null` 是关键 —— 后续 `write` 检查 `outboundBuffer == null` 直接 fail,避免关 channel 时还有新消息进来。`prepareToClose()` 在 NIO 默认返回 null,但 `NioSocketChannel` 在配置了 `SO_LINGER > 0` 时返回专用 executor —— 因为 `SO_LINGER` 会让 close 阻塞,不能在 EL 线程阻塞,所以放专用线程。`outboundBuffer.failFlushed` 把所有 pending write 失败(通知用户 promise 失败),`outboundBuffer.close` 释放所有 buffer。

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
// io/netty/channel/socket/nio/NioServerSocketChannel.java
@Override
protected void doClose() throws Exception {
    javaChannel().close();                                               // ★ JDK ServerSocketChannel.close()
}
```

**触发**:`AbstractUnsafe.close` 中 `doClose0(promise)`。
**返回**:无;通过 promise 通知。
**副作用**:**JDK channel 已关闭**,FD 释放。
**语义**:`NioServerSocketChannel.doClose` 直接调 JDK `ServerSocketChannel.close()`。`NioSocketChannel.doClose` 更复杂:处理半关闭(`SO_LINGER`、`outputShutdown`、对端 `FIN` 等),但核心仍是 `javaChannel().close()`。`closeFuture.setClosed()` 通知所有等 `closeFuture` 的(比如用户的 `f.channel().closeFuture().sync()`)。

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

    // As a user may call deregister() from within any method while doing processing in the ChannelPipeline,
    // we need to ensure we do the actual deregister operation later.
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
**语义**:`canceled` 用 `AtomicBoolean` 保证幂等(多次 cancel 只生效一次)。`key.cancel()` 标记 key 无效,selector 下次 select 时把它从 keys 中移除。`cancelledKeys++` 累计,超过 `CLEANUP_INTERVAL`(256)则设 `needsToSelectAgain = true` —— 在 Phase 6 步骤 6 的 `processSelectedKeysOptimized` 中检测到这个标志会重新 select,清理 selector 内部缓存(避免持有大量已 cancel 的 key)。`handle.unregistered()` 回调 `AbstractNioUnsafe`,可以做清理(比如关闭 JDK channel)。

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
| JDK `ServerSocketChannel` / `SocketChannel` | 已关闭,FD 已释放 |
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

**触发**:用户代码 `boss.shutdownGracefully()` / `worker.shutdownGracefully()`。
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
**语义**:`state` 用 CAS 修改,因为可能有多个线程同时调 shutdown。`wakeup = true` 表示需要唤醒 selector —— EL 线程可能阻塞在 `selector.select(timeout)`,必须 wakeup 才能立即感知状态变化。`WAKEUP_TASK` 是个空任务,offer 到 taskQueue 也能唤醒(因为 select 之前会检查 taskQueue)。`ensureThreadStarted` 处理边界情况:如果 state 是 `ST_NOT_STARTED`,先启动线程,启动后线程会检查 state 发现是 `ST_SHUTTING_DOWN`,直接走 shutdown 流程。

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
**语义**:关闭 selector 是最后一步,确保所有 SelectionKey 失效、FD 释放。如果之前有 channel 没关就关 selector,这些 channel 的 key 会自动 cancel(下次 select 时清理)。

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

**说明**:`shutdownGracefully()` 返回的 `terminationFuture` 完成,用户代码继续。`boss` 和 `worker` 都关闭后,ServerBootstrap 完整生命周期结束。

### Phase 结束状态

| 字段 / 资源 | 状态 |
|---|---|
| 所有 EL 线程 | 已退出 |
| 所有 JDK `Selector` | 已关闭 |
| `state` | `ST_TERMINATED` |
| `terminationFuture` | 已完成 |
| ServerBootstrap | 完整生命周期结束 |

---

## 附:关键设计点总结

1. **EventLoop 绑定是永久的** —— channel 一旦绑定到某个 EL,后续所有操作都在该 EL 线程执行,无需同步(Phase 4 步骤 1)。
2. **IoHandle 抽象解耦** —— 4.2 引入 `IoHandle`/`IoRegistration`/`IoHandler` 三层,让 channel 不直接接触 JDK selector,支持 NIO/Epoll/IoUring 共用(Phase 4 步骤 4-9)。
3. **两步注册** —— `interestOps=0` 注册,channelActive 后再提交读 ops,避免 pipeline 未就位时收到事件(Phase 4 步骤 7 + Phase 5 步骤 8-10)。
4. **selectedKeys 数组优化** —— 反射替换 JDK SelectorImpl 的 selectedKeys 字段,避免迭代器分配(Phase 0-1 步骤 6)。
5. **懒启动 EL 线程** —— `execute` 时才启动,节省资源(Phase 4 步骤 1)。
6. **attachment 解耦** —— `processSelectedKey` 通过 `k.attachment()` 拿 `DefaultNioRegistration`,不直接持有 channel,解耦 IO 策略(Phase 6 步骤 7)。
7. **wakeup 优化** —— `wakenUp` AtomicBoolean 减少 `selector.wakeup()` 调用(那是 expensive syscall)(Phase 6 步骤 4)。
8. **优雅关闭** —— `confirmShutdown` 静默期 + 硬超时,确保任务不丢(Phase 9 步骤 3)。
