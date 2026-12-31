use self::wasm_instance_env::WasmInstanceEnv;
use super::wasm_common::module_host_actor::{InitializationError, WasmModuleHostActor, WasmModuleInstance};
use super::wasm_common::{abi, ModuleCreationError};
use crate::config::WasmConfig;
use crate::energy::FunctionBudget;
use crate::error::NodesError;
use crate::module_host_context::ModuleCreationContext;
use crate::util::jobs::AllocatedJobCore;
use anyhow::Context;
use once_cell::sync::OnceCell;
use spacetimedb_paths::server::ServerDataDir;
use spacetimedb_sats::hash::Hash;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;
pub(in crate::host) use wasm_instance_env::WasmMemoryBytesMetric;
use wasmtime::{self, Engine, Linker, StoreContext, StoreContextMut};
pub use wasmtime_module::{WasmtimeAsyncModule, WasmtimeInstance, WasmtimeModule};

#[cfg(unix)]
mod pooling_stack_creator;
pub(crate) mod program_cache;
#[cfg(unix)]
mod schema_cache;
mod wasm_instance_env;
mod wasmtime_module;

type Prelinked = wasmtime::InstancePre<WasmInstanceEnv>;

type Programs = parking_lot::Mutex<HashMap<Hash, Weak<Compilation>>>;

struct Compilation {
    hash: Hash,
    programs: Weak<Programs>,
    // Cranelift retains scratch space in each engine, so unrelated programs must retire independently.
    engines: OnceCell<Engines>,
    modules: OnceCell<(Prelinked, Prelinked)>,
}

impl Drop for Compilation {
    fn drop(&mut self) {
        if let Some(programs) = self.programs.upgrade() {
            let mut programs = programs.lock();
            // A new launch can replace the expired weak reference before this destructor gets the lock.
            if programs
                .get(&self.hash)
                .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
            {
                programs.remove(&self.hash);
            }
        }
    }
}

pub struct WasmtimeRuntime {
    #[cfg(test)]
    compilation_count: std::sync::atomic::AtomicUsize,
    programs: Arc<Programs>,
    runtime: tokio::runtime::Handle,
    program_cache: Option<std::path::PathBuf>,
    schema_cache: Option<std::path::PathBuf>,
    sync_config: wasmtime::Config,
    async_config: Option<wasmtime::Config>,
    config: WasmConfig,
}

struct Engines {
    sync_engine: Engine,
    sync_linker: Box<Linker<WasmInstanceEnv>>,
    async_engine: Engine,
    async_linker: Box<Linker<WasmInstanceEnv>>,
}

const EPOCH_TICK_LENGTH: Duration = Duration::from_millis(10);

pub(crate) const EPOCH_TICKS_PER_SECOND: u64 = ticks_in_duration(Duration::from_secs(1));

pub(crate) const fn ticks_in_duration(duration: Duration) -> u64 {
    duration.div_duration_f64(EPOCH_TICK_LENGTH) as u64
}

pub(crate) fn epoch_ticker(mut on_tick: impl 'static + Send + FnMut() -> Option<()>) {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(EPOCH_TICK_LENGTH);
        loop {
            interval.tick().await;
            let Some(()) = on_tick() else {
                return;
            };
        }
    });
}

impl WasmtimeRuntime {
    pub fn new(data_dir: Option<&ServerDataDir>, config: WasmConfig) -> Self {
        Self {
            #[cfg(test)]
            compilation_count: Default::default(),
            programs: Default::default(),
            runtime: tokio::runtime::Handle::current(),
            program_cache: data_dir.map(|dir| dir.wasmtime_cache().0),
            schema_cache: None,
            sync_config: wasmtime_config(false),
            async_config: Some(wasmtime_config(true)),
            config,
        }
    }

    // The standalone inspector describes the module once and never runs procedures.
    // Validate both sets of imports against one image without optimizing for repeated calls.
    pub(super) fn for_schema_extraction(config: WasmConfig, cache: Option<std::path::PathBuf>) -> Self {
        let mut runtime = Self::new(None, config);
        runtime.sync_config.cranelift_opt_level(wasmtime::OptLevel::None);
        runtime.async_config = None;
        runtime.schema_cache = cache;
        runtime
    }

    fn new_engines(&self, hash: Hash) -> Engines {
        let cache = self.program_cache.as_ref().and_then(|root| {
            let mut config = wasmtime::CacheConfig::new();
            // Only program reachability retires a cache. Wasmtime 48 multiplies each
            // limit by the deletion percentage even when no quota has been exceeded.
            config
                .with_directory(program_cache::directory(root, hash))
                .with_file_count_soft_limit(u64::MAX)
                .with_files_total_size_soft_limit(u64::MAX)
                .with_file_count_limit_percent_if_deleting(1)
                .with_files_total_size_limit_percent_if_deleting(1);
            wasmtime::Cache::new(config)
                .inspect_err(|e| tracing::warn!("failed to set up wasmtime cache: {e:#}"))
                .ok()
        });
        let engine = |config: &wasmtime::Config| {
            let mut config = config.clone();
            if let Some(cache) = &cache {
                config.cache(Some(cache.clone()));
            }
            Engine::new(&config).unwrap()
        };
        let sync_engine = engine(&self.sync_config);
        let async_engine = self.async_config.as_ref().map(engine);
        // Launches may run on a worker outside the runtime that owns the epoch ticker.
        let _guard = self.runtime.enter();
        let weak_sync_engine = sync_engine.weak();
        // A shared engine must advance only once per tick.
        let weak_async_engine = async_engine.as_ref().map(Engine::weak);
        epoch_ticker(move || {
            let mut ticked = false;
            if let Some(engine) = weak_sync_engine.upgrade() {
                engine.increment_epoch();
                ticked = true;
            }
            if let Some(engine) = weak_async_engine.as_ref().and_then(|weak| weak.upgrade()) {
                engine.increment_epoch();
                ticked = true;
            }
            ticked.then_some(())
        });

        let mut sync_linker = Box::new(Linker::new(&sync_engine));
        WasmtimeModule::link_imports(&mut sync_linker).unwrap();

        let async_engine = async_engine.unwrap_or_else(|| sync_engine.clone());
        let mut async_linker = Box::new(Linker::new(&async_engine));
        WasmtimeAsyncModule::link_imports(&mut async_linker).unwrap();

        Engines {
            sync_engine,
            sync_linker,
            async_engine,
            async_linker,
        }
    }
}

fn wasmtime_config(async_support: bool) -> wasmtime::Config {
    let mut config = wasmtime::Config::new();
    config
        .cranelift_opt_level(wasmtime::OptLevel::Speed)
        .consume_fuel(true)
        .epoch_interruption(true)
        .wasm_backtrace_details(wasmtime::WasmBacktraceDetails::Enable);

    if async_support {
        // Procedure instances suspend while waiting for e.g. HTTP responses or the
        // transaction lock, so they run on fibers. Wasmtime makes a store async when it is
        // instantiated with `func_wrap_async` imports; this engine only sets up their stacks.
        // Main-lane instances use a separate engine with sync imports only, so reducers and
        // views do not pay Wasmtime's fiber overhead.
        #[cfg(unix)]
        config
            .async_stack_size(self::pooling_stack_creator::ASYNC_STACK_SIZE)
            .with_host_stack(self::pooling_stack_creator::PoolingStackCreator::new());
    }

    // Offer a compile-time flag for enabling perfmap generation,
    // so `perf` can display JITted symbol names.
    // Ideally we would be able to configure this at runtime via a flag to `spacetime start`,
    // but this is good enough for now.
    #[cfg(feature = "perfmap")]
    config.profiler(wasmtime::ProfilingStrategy::PerfMap);

    config
}

pub type Module = WasmModuleHostActor<WasmtimeModule>;
pub type ProcedureModule = WasmModuleHostActor<WasmtimeAsyncModule>;
pub type ModuleInstance = WasmModuleInstance<WasmtimeInstance>;

// Linux thread names expose at most 15 bytes, so keep the database identity
// suffix short enough to survive after the `wasm-` prefix.
const THREAD_NAME_DATABASE_ID_SUFFIX_LEN: usize = 10;

fn wasm_worker_thread_name(database_identity: &spacetimedb_lib::Identity) -> String {
    let hex = database_identity.to_hex();
    // We use the tail of the identity to avoid the common structured prefix.
    let suffix = &hex.as_str()[hex.as_str().len() - THREAD_NAME_DATABASE_ID_SUFFIX_LEN..];
    format!("wasm-{suffix}")
}

impl WasmtimeRuntime {
    // A cold disk cache lets every simultaneous publisher compile the same program.
    // Each live actor retains the prelinked code, but owns its own stores and database state.
    fn compilation(&self, hash: Hash) -> Arc<Compilation> {
        let mut programs = self.programs.lock();
        if let Some(existing) = programs.get(&hash).and_then(Weak::upgrade) {
            return existing;
        }
        let pending = Arc::new(Compilation {
            hash,
            programs: Arc::downgrade(&self.programs),
            engines: OnceCell::new(),
            modules: OnceCell::new(),
        });
        programs.insert(hash, Arc::downgrade(&pending));
        pending
    }

    fn modules(&self, hash: Hash, program_bytes: &[u8]) -> anyhow::Result<(WasmtimeModule, WasmtimeAsyncModule)> {
        // The registry lock is released before compilation so different programs can compile in parallel.
        let program = self.compilation(hash);
        let (sync, procedures) = program
            .modules
            .get_or_try_init(|| {
                #[cfg(test)]
                self.compilation_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let engines = program.engines.get_or_init(|| self.new_engines(hash));
                self.compile(engines, program_bytes)
            })?
            .clone();
        Ok((
            WasmtimeModule::new(sync, program.clone()),
            WasmtimeAsyncModule::new(procedures, program),
        ))
    }

    fn compile(&self, engines: &Engines, program_bytes: &[u8]) -> anyhow::Result<(Prelinked, Prelinked)> {
        let module = match &self.schema_cache {
            #[cfg(unix)]
            Some(dir) => schema_cache::compile(&engines.sync_engine, program_bytes, dir),
            _ => wasmtime::Module::new(&engines.sync_engine, program_bytes),
        }
        .map_err(|e| ModuleCreationError::WasmCompileError(e.into()))?;

        let func_imports = module
            .imports()
            .filter(|imp| matches!(imp.ty(), wasmtime::ExternType::Func(_)));
        let abi = abi::determine_spacetime_abi(func_imports, |imp| imp.module())?;

        abi::verify_supported(WasmtimeModule::IMPLEMENTED_ABI, abi)?;

        let module = engines
            .sync_linker
            .instantiate_pre(&module)
            .map_err(|e| InitializationError::Instantiation(e.into()))?;
        let procedure_module = if Engine::same(&engines.sync_engine, &engines.async_engine) {
            module.module().clone()
        } else {
            wasmtime::Module::new(&engines.async_engine, program_bytes)
                .map_err(|e| ModuleCreationError::WasmCompileError(e.into()))?
        };
        let procedure_module = engines
            .async_linker
            .instantiate_pre(&procedure_module)
            .map_err(|e| InitializationError::Instantiation(e.into()))?;

        Ok((module, procedure_module))
    }

    pub fn make_actor(
        &self,
        mcc: ModuleCreationContext,
        program_bytes: &[u8],
        core: AllocatedJobCore,
    ) -> anyhow::Result<super::module_host::ModuleWithInstance> {
        let (module, procedure_module) = self.modules(mcc.program_hash, program_bytes)?;
        let thread_name = wasm_worker_thread_name(&mcc.replica_ctx.database_identity);

        let (module, init_inst) = WasmModuleHostActor::new(mcc, module)?;
        let procedure_module = module.with_runtime_module(procedure_module)?;
        Ok(super::module_host::ModuleWithInstance::Wasm {
            module,
            procedure_module,
            thread_name,
            core,
            init_inst: Box::new(init_inst),
            procedure_instance_pool_size: self.config.procedure_instance_pool_size,
        })
    }
}

#[derive(Debug, derive_more::From)]
pub enum WasmError {
    Db(NodesError),
    BufferTooSmall,
    Wasm(anyhow::Error),
}

#[derive(Copy, Clone)]
struct WasmtimeFuel(u64);

impl WasmtimeFuel {}

impl From<FunctionBudget> for WasmtimeFuel {
    fn from(v: FunctionBudget) -> Self {
        // FunctionBudget being u64 is load-bearing here - if it was u128 and v was FunctionBudget::MAX,
        // truncating this result would mean that with set_store_fuel(budget.into()), get_store_fuel()
        // would be wildly different than the original `budget`, and the energy usage for the reducer
        // would be u64::MAX even if it did nothing. ask how I know.
        WasmtimeFuel(v.get())
    }
}

impl From<WasmtimeFuel> for FunctionBudget {
    fn from(v: WasmtimeFuel) -> Self {
        FunctionBudget::new(v.0)
    }
}

pub trait WasmPointee {
    type Pointer;
    fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError>;
    fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError>
    where
        Self: Sized;
}
macro_rules! impl_pointee {
    ($($t:ty),*) => {
        $(impl WasmPointee for $t {
            type Pointer = u32;
            fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError> {
                let bytes = self.to_le_bytes();
                mem.deref_slice_mut(ptr, bytes.len() as u32)?.copy_from_slice(&bytes);
                Ok(())
            }
            fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError> {
                Ok(Self::from_le_bytes(*mem.deref_array(ptr)?))
            }
        })*
    };
}
impl_pointee!(u8, u16, u32, u64);
impl_pointee!(super::wasm_common::RowIterIdx);

impl WasmPointee for spacetimedb_lib::Identity {
    type Pointer = u32;
    fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError> {
        let bytes = self.to_byte_array();
        mem.deref_slice_mut(ptr, bytes.len() as u32)?.copy_from_slice(&bytes);
        Ok(())
    }
    fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError> {
        Ok(Self::from_byte_array(*mem.deref_array(ptr)?))
    }
}

/// A `FileRef` crosses the ABI as its 32-byte little-endian `u256`, the same bytes as its BSATN.
impl WasmPointee for spacetimedb_lib::FileRef {
    type Pointer = u32;
    fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError> {
        let bytes = self.to_u256().to_le_bytes();
        mem.deref_slice_mut(ptr, bytes.len() as u32)?.copy_from_slice(&bytes);
        Ok(())
    }
    fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError> {
        Ok(Self::from_u256(spacetimedb_sats::u256::from_le_bytes(
            *mem.deref_array(ptr)?,
        )))
    }
}

/// A `FileId` crosses the ABI as its 16-byte little-endian `u128`.
impl WasmPointee for spacetimedb_lib::FileId {
    type Pointer = u32;
    fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError> {
        let bytes = self.0.to_le_bytes();
        mem.deref_slice_mut(ptr, bytes.len() as u32)?.copy_from_slice(&bytes);
        Ok(())
    }
    fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError> {
        Ok(Self(u128::from_le_bytes(*mem.deref_array(ptr)?)))
    }
}

impl WasmPointee for spacetimedb_lib::ConnectionId {
    type Pointer = u32;
    fn write_to(self, mem: &mut MemView, ptr: Self::Pointer) -> Result<(), MemError> {
        let bytes = self.as_le_byte_array();
        mem.deref_slice_mut(ptr, bytes.len() as u32)?.copy_from_slice(&bytes);
        Ok(())
    }
    fn read_from(mem: &mut MemView, ptr: Self::Pointer) -> Result<Self, MemError> {
        Ok(Self::from_le_byte_array(*mem.deref_array(ptr)?))
    }
}

type WasmPtr<T> = <T as WasmPointee>::Pointer;

/// Wraps access to WASM linear memory with some additional functionality.
#[derive(Clone, Copy)]
pub struct Mem {
    /// The underlying WASM `memory` instance.
    pub memory: wasmtime::Memory,
}

impl Mem {
    /// Constructs an instance of `Mem` from an exports map.
    pub fn extract(exports: &wasmtime::Instance, store: impl wasmtime::AsContextMut) -> anyhow::Result<Self> {
        Ok(Self {
            memory: exports.get_memory(store, "memory").context("no memory export")?,
        })
    }

    /// Creates and returns a view into the actual memory `store`.
    /// This view allows for reads and writes.
    pub fn view_and_store_mut<'a, T: 'static>(
        &self,
        store: impl Into<StoreContextMut<'a, T>>,
    ) -> (&'a mut MemView, &'a mut T) {
        let (mem, store_data) = self.memory.data_and_store_mut(store);
        (MemView::from_slice_mut(mem), store_data)
    }

    fn view<'a, T: 'static>(&self, store: impl Into<StoreContext<'a, T>>) -> &'a MemView {
        MemView::from_slice(self.memory.data(store))
    }
}

#[repr(transparent)]
pub struct MemView([u8]);

impl MemView {
    fn from_slice_mut(v: &mut [u8]) -> &mut Self {
        // SAFETY: MemView is repr(transparent) over [u8]
        unsafe { &mut *(v as *mut [u8] as *mut MemView) }
    }
    fn from_slice(v: &[u8]) -> &Self {
        // SAFETY: MemView is repr(transparent) over [u8]
        unsafe { &*(v as *const [u8] as *const MemView) }
    }

    /// Get a byte slice of wasm memory given a pointer and a length.
    pub fn deref_slice(&self, offset: WasmPtr<u8>, len: u32) -> Result<&[u8], MemError> {
        if offset == 0 {
            return Err(MemError::Null);
        }
        self.0
            .get(offset as usize..)
            .and_then(|s| s.get(..len as usize))
            .ok_or(MemError::OutOfBounds)
    }

    /// Get a utf8 slice of wasm memory given a pointer and a length.
    fn deref_str(&self, offset: WasmPtr<u8>, len: u32) -> Result<&str, MemError> {
        let b = self.deref_slice(offset, len)?;
        std::str::from_utf8(b).map_err(MemError::Utf8)
    }

    /// Lossily get a utf8 slice of wasm memory given a pointer and a length, converting any
    /// non-utf8 bytes to `U+FFFD REPLACEMENT CHARACTER`.
    fn deref_str_lossy(&self, offset: WasmPtr<u8>, len: u32) -> Result<Cow<'_, str>, MemError> {
        self.deref_slice(offset, len).map(String::from_utf8_lossy)
    }

    /// Get a mutable byte slice of wasm memory given a pointer and a length;
    fn deref_slice_mut(&mut self, offset: WasmPtr<u8>, len: u32) -> Result<&mut [u8], MemError> {
        if offset == 0 {
            return Err(MemError::Null);
        }
        self.0
            .get_mut(offset as usize..)
            .and_then(|s| s.get_mut(..len as usize))
            .ok_or(MemError::OutOfBounds)
    }

    /// Get a byte array of wasm memory the size of `N`.
    fn deref_array<const N: usize>(&self, offset: WasmPtr<u8>) -> Result<&[u8; N], MemError> {
        Ok(self.deref_slice(offset, N as u32)?.try_into().unwrap())
    }
}

/// An error that can result from operations on [`MemView`].
#[derive(thiserror::Error, Debug)]
pub enum MemError {
    #[error("out of bounds pointer passed to a spacetime function")]
    OutOfBounds,
    #[error("null pointer passed to a spacetime function")]
    Null,
    #[error("invalid utf8 passed to a spacetime function")]
    Utf8(#[from] std::str::Utf8Error),
}

impl From<MemError> for WasmError {
    fn from(err: MemError) -> Self {
        WasmError::Wasm(err.into())
    }
}

/// Extension trait to gracefully handle null `WasmPtr`s, e.g.
/// `mem.deref_slice(ptr, len).check_nullptr()? == Option<&[u8]>`.
trait NullableMemOp<T> {
    fn check_nullptr(self) -> Result<Option<T>, MemError>;
}
impl<T> NullableMemOp<T> for Result<T, MemError> {
    fn check_nullptr(self) -> Result<Option<T>, MemError> {
        match self {
            Ok(x) => Ok(Some(x)),
            Err(MemError::Null) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Engines {
        fn weak(&self) -> [wasmtime::EngineWeak; 2] {
            [self.sync_engine.weak(), self.async_engine.weak()]
        }
    }

    // (module (import "spacetime_10.1" "bytes_source_remaining_length" (func (param i32 i32) (result i32))))
    const IMPORTING_MODULE: &[u8] = b"\0asm\x01\0\0\0\x01\x07\x01\x60\x02\x7f\x7f\x01\x7f\
                     \x02\x30\x01\x0espacetime_10.1\x1dbytes_source_remaining_length\0\0";

    #[tokio::test]
    async fn schema_extraction_links_both_lanes_to_one_compiled_module() -> anyhow::Result<()> {
        let runtime = WasmtimeRuntime::for_schema_extraction(WasmConfig::default(), None);
        let (main, procedures) = runtime.compile(&runtime.new_engines(Hash::ZERO), IMPORTING_MODULE)?;
        assert!(wasmtime::Module::same(main.module(), procedures.module()));
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_launches_compile_once_per_live_program() -> anyhow::Result<()> {
        use spacetimedb_sats::hash::hash_bytes;
        use std::sync::atomic::Ordering;
        use std::sync::Barrier;

        let wasm = IMPORTING_MODULE;
        // Add a memory section to make a second valid program.
        let other = [wasm, b"\x05\x03\x01\0\x01"].concat();
        let runtime = WasmtimeRuntime::new(None, WasmConfig::default());
        let programs = [wasm, &other, wasm, &other];
        let start = Barrier::new(programs.len());
        let launch = |bytes: &[u8]| runtime.modules(hash_bytes(bytes), bytes);
        let actors = std::thread::scope(|scope| {
            let start = &start;
            let threads = programs.map(|bytes| {
                scope.spawn(move || {
                    start.wait();
                    launch(bytes)
                })
            });
            threads.map(|thread| thread.join().unwrap().unwrap())
        });
        assert_eq!(runtime.compilation_count.load(Ordering::Relaxed), 2);
        let first = runtime.programs.lock()[&hash_bytes(wasm)].clone();
        let second = runtime.programs.lock()[&hash_bytes(&other)].clone();
        let held = first.upgrade().unwrap().engines.get().unwrap().weak();
        let retired = second.upgrade().unwrap().engines.get().unwrap().weak();
        let (main, procedures) = launch(wasm)?;
        drop(actors);
        assert!(!runtime.programs.lock().contains_key(&hash_bytes(&other)));
        assert!(second.upgrade().is_none());
        assert!(retired.iter().all(|engine| engine.upgrade().is_none()));
        assert!(held.iter().all(|engine| engine.upgrade().is_some()));
        assert!(first.upgrade().is_some());
        drop(main);
        let later = launch(wasm)?;
        assert_eq!(runtime.compilation_count.load(Ordering::Relaxed), 2);
        drop(procedures);
        assert!(first.upgrade().is_some());
        drop(later);
        assert!(runtime.programs.lock().is_empty());
        assert!(first.upgrade().is_none());
        assert!(held.iter().all(|engine| engine.upgrade().is_none()));
        drop(launch(wasm)?);
        assert_eq!(runtime.compilation_count.load(Ordering::Relaxed), 3);
        Ok(())
    }

    #[tokio::test]
    async fn late_cleanup_preserves_a_replacement_for_the_same_program() {
        let runtime = WasmtimeRuntime::new(None, WasmConfig::default());
        let hash = spacetimedb_sats::hash::hash_bytes(b"program");
        let original = runtime.compilation(hash);
        // Model the interval after the strong count reaches zero but before Drop acquires the lock.
        runtime.programs.lock().remove(&hash);
        let replacement = runtime.compilation(hash);
        drop(original);
        assert!(Arc::ptr_eq(&replacement, &runtime.compilation(hash)));
        drop(replacement);
        assert!(runtime.programs.lock().is_empty());
    }

    #[tokio::test]
    async fn both_engines_reuse_cached_code_after_retirement() -> anyhow::Result<()> {
        // (module (func (export "answer") (result i32) i32.const 42))
        const WASM: &[u8] = b"\0asm\x01\0\0\0\x01\x05\x01\x60\0\x01\x7f\x03\x02\x01\0\x07\x0a\x01\x06answer\0\0\x0a\x06\x01\x04\0\x41\x2a\x0b";

        fn compile_and_call(engine: &Engine) -> anyhow::Result<wasmtime::Module> {
            let module = wasmtime::Module::new(engine, WASM)?;
            let mut store = wasmtime::Store::new(engine, ());
            store.set_fuel(1000)?;
            store.set_epoch_deadline(u64::MAX / 2);
            let instance = wasmtime::Instance::new(&mut store, &module, &[])?;
            let answer = instance.get_typed_func::<(), i32>(&mut store, "answer")?;
            assert_eq!(answer.call(&mut store, ())?, 42);
            Ok(module)
        }

        // Separate directories force a cold miss in each lane even if their cache keys coincide.
        let dir = tempfile::tempdir()?;
        let cache = |lane: &str| {
            let mut config = wasmtime::CacheConfig::new();
            config.with_directory(dir.path().join(lane));
            wasmtime::Cache::new(config)
        };
        let sync_cache = cache("sync")?;
        let async_cache = cache("async")?;
        let mut runtime = WasmtimeRuntime::new(None, WasmConfig::default());
        runtime.sync_config.cache(Some(sync_cache.clone()));
        runtime.async_config.as_mut().unwrap().cache(Some(async_cache.clone()));

        for expected_hits in [0, 1] {
            let program = runtime.compilation(spacetimedb_sats::hash::hash_bytes(WASM));
            let engines = program.engines.get_or_init(|| runtime.new_engines(program.hash));
            let prior = engines.weak();
            let sync_module = compile_and_call(&engines.sync_engine)?;
            let async_module = compile_and_call(&engines.async_engine)?;
            let main = WasmtimeModule::new(engines.sync_linker.instantiate_pre(&sync_module)?, program.clone());
            let procedures =
                WasmtimeAsyncModule::new(engines.async_linker.instantiate_pre(&async_module)?, program.clone());
            for cache in [&sync_cache, &async_cache] {
                assert_eq!(cache.cache_misses(), 1);
                assert_eq!(cache.cache_hits(), expected_hits);
            }
            drop((sync_module, async_module, program, main, procedures));
            assert!(prior.iter().all(|engine| engine.upgrade().is_none()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn engines_are_shared_until_the_last_module_is_released() -> anyhow::Result<()> {
        let runtime = WasmtimeRuntime::new(None, WasmConfig::default());
        let hash = spacetimedb_sats::hash::hash_bytes(IMPORTING_MODULE);
        let (main, procedures) = runtime.modules(hash, IMPORTING_MODULE)?;
        let prior = runtime.compilation(hash).engines.get().unwrap().weak();
        drop(main);
        let current = runtime.compilation(hash);
        let engines = current.engines.get().unwrap();
        assert!(Engine::same(&prior[0].upgrade().unwrap(), &engines.sync_engine));
        assert!(Engine::same(&prior[1].upgrade().unwrap(), &engines.async_engine));
        drop(current);
        drop(procedures);
        assert!(prior.iter().all(|engine| engine.upgrade().is_none()));
        let _next = runtime.modules(hash, IMPORTING_MODULE)?;
        assert_eq!(runtime.compilation_count.load(std::sync::atomic::Ordering::Relaxed), 2);
        Ok(())
    }
}
