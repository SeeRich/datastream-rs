use std::any::Any;
use std::sync::{Arc, Mutex, RwLock};
use std::thread;

// Type erased, thread-safe DataBlock
type DataBlock = Arc<RwLock<dyn Any>>;

// Enumeration encapsulating different StreamComponents
enum StreamComponent {
    Source(Arc<Mutex<dyn StreamSource>>),
    Processor(Arc<Mutex<dyn StreamProcessor>>),
    Visitor(Arc<Mutex<dyn StreamVisitor>>),
}

// Trait for components that can be connected in a processing tree
trait Connectable: Send + Sync {
    fn get_connections(&self) -> &mut Vec<Arc<Mutex<StreamComponent>>>;

    fn connect(&self, next: Arc<Mutex<dyn Connectable>>) {
        self.get_connections().iter().for_each(|connection| {
            connection
                .lock()
                .unwrap()
                .push(next.lock().unwrap().clone())
        });
    }

    fn push(&self, data_block: DataBlock) {
        self.get_connections()
            .iter()
            .for_each(|connection| connection.lock().unwrap().push(data.clone()));
    }

    fn output_to_connections(&self, data: T) {
        self.get_connections()
            .iter()
            .for_each(|connection| connection.lock().unwrap().push(data.clone()));
    }
}

// Trait for a source in the streaming data pipeline
trait StreamSource: Connectable {}

// Trait for a processor in the streaming data pipeline
trait StreamProcessor: Connectable {
    /// Accepts a DataBlock and outputs a DataBlock
    fn process(&self, data_block: DataBlock) -> DataBlock;
}

// Trait for a visitor in the streaming data pipeline
trait StreamVisitor: Connectable {
    fn visit(&self, data_block: DataBlock);
}

// Struct representing an example source component
struct IntSource {
    connections: Vec<Arc<Mutex<StreamComponent>>>,
}

impl IntSource {
    fn new() -> Self {
        IntSource {
            connections: Vec::new(),
        }
    }
}

impl Connectable for IntSource {
    fn get_connections(&self) -> &mut Vec<Arc<Mutex<StreamComponent>>> {
        self.connections.as_mut()
    }
}

impl StreamSource for IntSource {}

// Struct representing an example processor component. Takes int blocks of DataBlocks of integers
// and outputs DataBlocks of floats.
struct IntProcessor {
    connections: Vec<Arc<Mutex<StreamComponent>>>,
}

impl IntProcessor {
    fn new() -> Self {
        IntProcessor {
            connections: Vec::new(),
        }
    }
}

impl Connectable for IntProcessor {
    fn get_connections(&self) -> &mut Vec<Arc<Mutex<StreamComponent>>> {
        self.connections.as_mut()
    }
}

impl StreamProcessor for IntProcessor {
    fn process(&self, data: IntBlock) -> FloatBlock {
        // Processor-specific implementation
        // Process data and push to connected components
        let output_block = FloatBlock::new();
        output_block
    }
}

// Struct representing an example visitor component
struct FloatVisitor {
    connections: Vec<Arc<Mutex<StreamComponent>>>,
}

impl FloatVisitor {
    fn new() -> Self {
        FloatVisitor {
            connections: Vec::new(),
        }
    }
}

impl Connectable for FloatVisitor {
    fn get_connections(&self) -> &mut Vec<Arc<Mutex<StreamComponent>>> {
        self.connections.as_mut()
    }
}

impl StreamVisitor for FloatVisitor {
    fn visit(&self, data_block: DataBlock) {
        println!("Visitor data: {}", data_block);
    }
}

struct IntBlock {
    data: Arc<Mutex<u128>>,
}

struct FloatBlock {
    data: Arc<Mutex<f64>>,
}

impl IntBlock {
    fn new() -> IntBlock {
        IntBlock {
            data: Arc::new(Mutex::new(0u128)),
        }
    }
}

impl Default for IntBlock {
    fn default() -> IntBlock {
        Self::new()
    }
}

fn main() {
    // Create instances of your components
    let source = IntSource::new();
    let processor = IntProcessor::new();
    let visitor = FloatVisitor::new();

    // Connect components to form a processing tree
    let source_clone = Arc::new(source);
    let processor_clone = Arc::new(processor);
    let visitor_clone = Arc::new(visitor);

    source_clone.connect(Arc::clone(&processor_clone));
    processor_clone.connect(Arc::clone(&visitor_clone));

    // Spawn threads for parallel processing
    let source_thread = thread::spawn(move || {
        // Generate and push data from the source
        source_clone.push(OutputBlock);
    });

    // Wait for threads to finish
    source_thread.join().unwrap();
}
