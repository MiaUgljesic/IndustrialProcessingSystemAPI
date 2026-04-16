using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;

namespace IndustrialSystem
{
    class Program
    {
        private static object _fileLock = new object();

        static async Task Main(string[] args)
        {
            // 1. Čitanje konfiguracije
            Console.WriteLine($"Tražim fajl na: {Path.GetFullPath("SystemConfig.xml")}");
            XDocument config = XDocument.Load("SystemConfig.xml"); // Pazi da ime fajla odgovara
            var root = config.Root; // <SystemConfig>

            int workerCount = int.Parse(root.Element("WorkerCount").Value);
            int maxQueue = int.Parse(root.Element("MaxQueueSize").Value);

            ProcessingSystem system = new ProcessingSystem(workerCount, maxQueue);

            // Pretplata na evente
            system.JobCompleted += async (id, result, status) => { await WriteLogAsync($"[{DateTime.Now}] [{status}] {id}, {result}"); };
            system.JobFailed += async (id, result, status) => { await WriteLogAsync($"[{DateTime.Now}] [{status}] {id}, {result}"); };

            Console.WriteLine("Sistem inicijalizovan. Učitavam početne poslove iz XML-a...");

            // 2. Inicijalno učitavanje poslova iz XML-a
            foreach (var jobXml in root.Descendants("Job"))
            {
                    Job initialJob = new Job
                    {
                        Id = Guid.NewGuid(), // Nema GUID-a u XML-u, pa generišemo
                        Type = Enum.Parse<JobType>(jobXml.Attribute("Type").Value),
                        Payload = jobXml.Attribute("Payload").Value,
                        Priority = int.Parse(jobXml.Attribute("Priority").Value)
                    };

                    system.Submit(initialJob);
            }
            

            Console.WriteLine("Početni poslovi ubačeni. Pokrećem nasumične producente...");

            // 3. Pokretanje "Producenata" (kao iz prethodnog koda)
            for (int i = 0; i < 5; i++) // Dijagram kaže 5 Producer Threads!
            {
                Task.Run(() => ProducerLoop(system));
            }

            Console.ReadLine();
        }

        private static async Task WriteLogAsync(string message)
        {
            // Obezbedjivanje da više niti ne piše u isti log istovremeno
            // SemaphoreSlim se može koristiti, ili jednostavno sinhrono upisivanje unutar lock-a
            // Zbog zahteva da upis bude async, koristimo SemaphoreSlim
            SemaphoreSlim fileSemaphore = new SemaphoreSlim(1, 1);
            await fileSemaphore.WaitAsync();
            try
            {
                await File.AppendAllTextAsync("system_events.log", message + Environment.NewLine);
                Console.WriteLine(message); // Ispis i na konzolu radi lakšeg praćenja
            }
            finally
            {
                fileSemaphore.Release();
            }
        }

        private static async Task ProducerLoop(ProcessingSystem system)
        {
            Random rnd = new Random();
            while (true)
            {
                try
                {
                    JobType type = rnd.NextDouble() > 0.5 ? JobType.Prime : JobType.IO;
                    string payload = type == JobType.Prime
                        ? $"{rnd.Next(100, 10000)},{rnd.Next(1, 10)}" // Primer: "5000,4"
                        : $"{rnd.Next(100, 2500)}"; // IO simulacija kašnjenja, šansa da fail-uje (preko 2000ms)

                    Job newJob = new Job
                    {
                        Id = Guid.NewGuid(),
                        Type = type,
                        Payload = payload,
                        Priority = rnd.Next(1, 10) // 1 je najveći
                    };

                    JobHandle handle = system.Submit(newJob);

                    // Primer time-independent provere:
                    // Ako želimo možemo ovde awaitovati handle.Result bez blokiranja niti
                    // _ = handle.Result.ContinueWith(t => Console.WriteLine($"Job from main finished: {t.Status}"));
                }
                catch (Exception ex)
                {
                    // Ako je queue full ili slično
                    Console.WriteLine($"Producer warning: {ex.Message}");
                }

                await Task.Delay(rnd.Next(500, 1500)); // Pauza pre kreiranja sledećeg posla
            }
        }
    }
}