using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using static IndustrialSystem.SystemConstants;

namespace IndustrialSystem
{
    class Program
    {
        // Global semaphore to ensure sequential access to the log file across multiple threads
        private static readonly SemaphoreSlim _fileSemaphore = new SemaphoreSlim(1, 1);

        static async Task Main(string[] args)
        {

            // Clean start 
            InitializeStorage();

            // 1. Configuration Loading
            // Extracting system parameters from the XML configuration file
            XDocument config = XDocument.Load(ConfigFilePath);
            var root = config.Root;

            int workerCount = int.Parse(root.Element("WorkerCount").Value);
            int maxQueue = int.Parse(root.Element("MaxQueueSize").Value);

            // Initializing the core processing engine
            ProcessingSystem system = new ProcessingSystem(workerCount, maxQueue);

            // 2. Event Subscriptions
            // Subscribing to system events to perform asynchronous logging
            system.JobCompleted += async (id, result, status) =>
            {
                await WriteLogAsync($"[{DateTime.Now}] [{status}] {id}, {result}");
            };

            system.JobFailed += async (id, result, status) =>
            {
                await WriteLogAsync($"[{DateTime.Now}] [{status}] {id}, {result}");
            };

            Console.WriteLine("System initialized. Loading jobs from XML...");

            // 3. Initial Data Ingestion
            // Reading predefined jobs from XML and submitting them to the priority queue
            foreach (var jobXml in root.Descendants("Job"))
            {
                Job initialJob = new Job
                {
                    Id = Guid.NewGuid(), // Generating a unique identifier for the XML job
                    Type = Enum.Parse<JobType>(jobXml.Attribute("Type").Value),
                    Payload = jobXml.Attribute("Payload").Value,
                    Priority = int.Parse(jobXml.Attribute("Priority").Value)
                };

                system.Submit(initialJob);
            }

            Console.WriteLine("Initial jobs submitted. Running random producers...");

            // 4. Producer Simulation
            // Scaling the system by running 5 independent producer tasks
            for (int i = 0; i < workerCount; i++)
            {
                Task.Run(() => ProducerLoop(system));
            }

            // Keep the application running
            Console.ReadLine();
        }

        private static void InitializeStorage()
        {
            try
            {

                // Clean up the log file
                if (File.Exists(LogFilePath))
                {
                    File.Delete(LogFilePath);
                    Console.WriteLine("[Setup] Existing log file removed.");
                }

                // Clean up the reports directory
                if (Directory.Exists(ReportsDirectory))
                {
                    Directory.Delete(ReportsDirectory, true);
                    Console.WriteLine("[Setup] Reports directory cleared.");
                }
            }
            catch (IOException ex)
            {
                Console.WriteLine($"[Setup Error] Files are currently in use: {ex.Message}");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[Setup Error] Unexpected error during initialization: {ex.Message}");
            }
        }
        private static async Task WriteLogAsync(string message)
        {
            // Thread-safe asynchronous logging using SemaphoreSlim
            await _fileSemaphore.WaitAsync();
            try
            {
                await File.AppendAllTextAsync(LogFilePath, message + Environment.NewLine);
                Console.WriteLine(message);
            }
            finally
            {
                // Ensure the semaphore is released even if an I/O exception occurs
                _fileSemaphore.Release();
            }
        }

        private static async Task ProducerLoop(ProcessingSystem system)
        {
            Random rnd = new Random();
            Console.WriteLine("[Producer] Thread started successfully...");

            while (true)
            {
                try
                {
                    // Simulating variable production intervals
                    await Task.Delay(rnd.Next(5000, 10000));

                    // Randomly generating job data (Prime calculation or IO delay)
                    JobType type = rnd.NextDouble() > 0.5 ? JobType.Prime : JobType.IO;
                    string payload = (type == JobType.Prime)
                        ? $"numbers:{rnd.Next(20000, 40000)},threads:{rnd.Next(1, 8)}"
                        : $"delay:{rnd.Next(100, 2600)}";

                    Job newJob = new Job
                    {
                        Id = Guid.NewGuid(),
                        Type = type,
                        Payload = payload,
                        Priority = rnd.Next(1, 10) // Lower values = higher priority
                    };

                    Console.WriteLine($"[Producer] Attempting to submit job {newJob.Id.ToString().Substring(0, 8)}...");
                    system.Submit(newJob);
                }
                catch (Exception ex)
                {
                    // Handle submission failures without crashing the producer thread
                    Console.WriteLine($"[Producer Error] Submission failed: {ex.Message}");
                }
            }
        }
    }
}