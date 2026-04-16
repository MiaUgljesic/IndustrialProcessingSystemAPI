using System;
using System.Threading.Tasks;

namespace IndustrialSystem
{
    public enum JobType
    {
        Prime,
        IO
    }

    public class Job
    {
        public Guid Id { get; set; }
        public JobType Type { get; set; }
        public string Payload { get; set; }
        public int Priority { get; set; } // Manji broj = veci prioritet
    }

    public class JobHandle
    {
        public Guid Id { get; set; }
        public Task<int> Result { get; set; }
    }

    // Pomocna klasa za LINQ izvestaje
    public class JobRecord
    {
        public Job Job { get; set; }
        public string Status { get; set; } // "SUCCESS", "FAILED", "ABORT"
        public TimeSpan Duration { get; set; }
    }
}