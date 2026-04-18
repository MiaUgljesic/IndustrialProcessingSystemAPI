using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using static IndustrialSystem.SystemConstants;

namespace IndustrialSystem
{
    public class ProcessingSystem
    {
        // Thread-safe priority queue for job management
        private readonly PriorityQueue<Job, int> _queue = new PriorityQueue<Job, int>();

        // Internal state tracking for all jobs and their completion sources
        private readonly Dictionary<Guid, Job> _allJobs = new Dictionary<Guid, Job>();
        private readonly Dictionary<Guid, TaskCompletionSource<int>> _tcsMap = new Dictionary<Guid, TaskCompletionSource<int>>();
        private readonly List<JobRecord> _history = new List<JobRecord>();

        // Critical section synchronization object
        private readonly object _lock = new object();

        private readonly int _maxQueueSize;
        private int _reportIndex = 0; // Index for circular XML report logging (0-9)

        // Asynchronous event delegates for status notifications
        public event Func<Guid, int, string, Task> JobCompleted;
        public event Func<Guid, int, string, Task> JobFailed;

        public ProcessingSystem(int workerCount, int maxQueueSize)
        {
            _maxQueueSize = maxQueueSize;

            // 1. Consumer Initialization
            // Bootstrapping worker threads to process jobs from the queue
            for (int i = 0; i < workerCount; i++)
            {
                Thread worker = new Thread(WorkerLoop) { IsBackground = true };
                worker.Start();
            }

            // 2. Reporting Engine
            // Starting a background task for periodic LINQ-based statistics generation
            Task.Run(ReportLoopAsync);
        }

        public JobHandle Submit(Job job)
        {
            lock (_lock)
            {
                // Idempotency check: Ensure the job ID is unique within the current session
                if (_allJobs.ContainsKey(job.Id))
                    return null;

                // Prevent system overload by limiting queue size
                if (_queue.Count >= _maxQueueSize)
                    throw new InvalidOperationException("Queue is full!");

                var tcs = new TaskCompletionSource<int>();

                _allJobs[job.Id] = job;
                _tcsMap[job.Id] = tcs;
                _queue.Enqueue(job, job.Priority);

                // Signaling a waiting worker thread that a new job is available
                Monitor.Pulse(_lock);

                return new JobHandle { Id = job.Id, Result = tcs.Task };
            }
        }

        private void WorkerLoop()
        {
            while (true)
            {
                Job currentJob = null;
                TaskCompletionSource<int> currentTcs = null;

                lock (_lock)
                {
                    // Thread sleeps until signaled by Pulse()
                    while (_queue.Count == 0)
                    {
                        Monitor.Wait(_lock);
                    }

                    // Retrieving the highest priority job from the queue
                    currentJob = _queue.Dequeue();
                    currentTcs = _tcsMap[currentJob.Id];
                }

                // Processing is performed outside the lock to maximize concurrency
                _ = ProcessJobWithRetryAsync(currentJob, currentTcs);
            }
        }

        private async Task ProcessJobWithRetryAsync(Job job, TaskCompletionSource<int> tcs)
        {
            int attempts = 0;
            bool success = false;
            Stopwatch sw = new Stopwatch();

            // Fault Tolerance: Retry logic for handling transient failures or timeouts
            while (attempts < 3 && !success)
            {
                attempts++;
                sw.Restart();

                // Competitive task execution with a 2-second timeout constraint
                var processTask = ExecuteJobLogicAsync(job);
                var timeoutTask = Task.Delay(2000);

                var completedTask = await Task.WhenAny(processTask, timeoutTask);
                sw.Stop();

                if (completedTask == processTask)
                {
                    // Success path: Job finished within the time limit
                    int result = await processTask;
                    success = true;

                    tcs.TrySetResult(result);
                    if (JobCompleted != null) await JobCompleted.Invoke(job.Id, result, "SUCCESS");

                    // Recording metrics for the reporting engine
                    lock (_lock) _history.Add(new JobRecord { Job = job, Status = "SUCCESS", Duration = sw.Elapsed });
                }
                else
                {
                    // Failure path: Timeout reached
                    if (JobFailed != null) await JobFailed.Invoke(job.Id, 0, $"FAILED (Attempt {attempts})");
                }
            }

            if (!success)
            {
                //  Job aborted after all retry attempts
                if (JobFailed != null) await JobFailed.Invoke(job.Id, 0, "ABORT");
                tcs.TrySetException(new TimeoutException("Job aborted after 3 failed attempts."));
                lock (_lock) _history.Add(new JobRecord { Job = job, Status = "ABORT", Duration = sw.Elapsed });
            }
        }

        private async Task<int> ExecuteJobLogicAsync(Job job)
        {
            // Data sanitization for the payload
            string cleanPayload = job.Payload.Replace("_", "");

            if (job.Type == JobType.Prime)
            {
                // Parsing CPU-intensive task parameters
                var parts = cleanPayload.Split(',');
                int maxVal = int.Parse(parts[0].Split(':')[1]);
                int threads = Math.Clamp(int.Parse(parts[1].Split(':')[1]), 1, 8);

                // Offloading heavy computation to the ThreadPool
                return await Task.Run(() => CalculatePrimes(maxVal, threads));
            }
            else // IO-bound task simulation
            {
                int delay = int.Parse(cleanPayload.Split(':')[1]);
                await Task.Delay(delay);
                return new Random().Next(0, 101);
            }
        }

        private int CalculatePrimes(int maxVal, int threads)
        {
            int count = 0;
            object primeLock = new object();

            // Parallel computation using multiple cores based on job configuration
            Parallel.For(2, maxVal + 1, new ParallelOptions { MaxDegreeOfParallelism = threads }, i =>
            {
                bool isPrime = true;
                for (int j = 2; j <= Math.Sqrt(i); j++)
                {
                    if (i % j == 0) { isPrime = false; break; }
                }
                if (isPrime)
                {
                    // Atomic increment simulation using lock for the shared counter
                    lock (primeLock) count++;
                }
            });
            return count;
        }

        private async Task ReportLoopAsync()
        {
            if (!Directory.Exists(ReportsDirectory)) Directory.CreateDirectory(ReportsDirectory);

            while (true)
            {
                // Generating report every minute
                await Task.Delay(TimeSpan.FromMinutes(1));

                List<JobRecord> currentHistory;
                lock (_lock)
                {
                    currentHistory = _history.ToList();
                }

                // Using LINQ to group and aggregate processing history
                var reportData = from x in currentHistory
                                 group x by x.Job.Type into g
                                 select new
                                 {
                                     Type = g.Key,
                                     CompletedCount = g.Count(x => x.Status == "SUCCESS"),
                                     AvgTimeMs = g.Any(x => x.Status == "SUCCESS")
                                         ? g.Where(x => x.Status == "SUCCESS").Average(x => x.Duration.TotalMilliseconds)
                                         : 0,
                                     FailedRecords = (from f in g
                                                      where f.Status == "ABORT"
                                                      orderby f.Job.Priority
                                                      select f).ToList()
                                 };

                // XML serialization of analyzed data
                XElement xml = new XElement("Report",
                    reportData.Select(r => new XElement("JobGroup",
                        new XAttribute("Type", r.Type),
                        new XElement("Completed", r.CompletedCount),
                        new XElement("AverageTimeMs", r.AvgTimeMs),
                        new XElement("FailedJobs",
                            r.FailedRecords.Select(f => new XElement("Job", new XAttribute("Id", f.Job.Id), new XAttribute("Priority", f.Job.Priority)))
                        )
                    ))
                );

                // Circular logging: Overwriting files to maintain exactly 10 report files
                string filePath = $"{ReportsDirectory}\\report_{_reportIndex}.xml";
                xml.Save(filePath);

                _reportIndex = (_reportIndex + 1) % 10;
            }
        }

        public Job GetJob(Guid id)
        {
            lock (_lock)
            {
                if (_allJobs.TryGetValue(id, out Job job))
                {
                    return new Job
                    {
                        Id = job.Id,
                        Type = job.Type,
                        Payload = job.Payload,
                        Priority = job.Priority
                    };
                }
                return null; 
            }
        }

        public IEnumerable<Job> GetTopJobs(int n)
        {
            lock (_lock)
            {
                // UnorderedItems allows us to look at the elements without removing them (no dequeue)
                // Since the queue doesn't guarantee order during iteration, we sort manually
                return _queue.UnorderedItems
                    .Select(x => x.Element)                 // Get the Job objects
                    .OrderByDescending(j => j.Priority)      // Sort by priority (highest first)
                    .Take(n)                                // Take only the requested N items
                    .ToList();                              // Create a copy while still inside the lock
            }
        }
    }
}