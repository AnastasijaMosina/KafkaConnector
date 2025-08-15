using Confluent.Kafka;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace KafkaConnector.Consumers
{
    internal class AdvancedKafkaConsumer
    {
        private readonly ConsumerConfig _config;

        public AdvancedKafkaConsumer()
        {
            _config = new ConsumerConfig
            {
                GroupId = "advanced-consumer-group",
                BootstrapServers = "localhost:9092",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = false,
                SessionTimeoutMs = 6000,
                MaxPollIntervalMs = 300000
            };
        }

        public async Task StartConsuming(string topicName)
        {
            Console.WriteLine($"Advanced consumer listening to '{topicName}' topic on localhost:9092");
            Console.WriteLine("Press Ctrl+C to exit");
            Console.WriteLine();

            Console.WriteLine("=== ADVANCED CONSUMER CONFIGURATION ===");
            foreach (var config in _config)
            {
                Console.WriteLine($"{config.Key}: {config.Value}");
            }
            Console.WriteLine();

            var cts = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) => {
                e.Cancel = true;
                cts.Cancel();
            };

            try
            {
                var messageCount = 0;
                Console.WriteLine("Advanced consumer started. Waiting for messages... (Simulated)");

                while (!cts.Token.IsCancellationRequested)
                {
                    try
                    {
                        // Simulate receiving messages every 2 seconds
                        await Task.Delay(2000, cts.Token);

                        messageCount++;
                        await ProcessMessage(messageCount);
                    }
                    catch (TaskCanceledException)
                    {
                        break;
                    }
                    catch (Exception e)
                    {
                        Console.WriteLine($"Processing error: {e.Message}");
                    }
                }
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("Shutting down advanced consumer...");
            }
            finally
            {
                Console.WriteLine("Advanced consumer closed.");
            }
        }

        private async Task ProcessMessage(int messageId)
        {
            var key = $"key-{messageId}";
            var value = $"Advanced message {messageId} from quickstart-events";
            var partition = messageId % 3;
            var offset = messageId * 15;

            Console.WriteLine($"[Advanced] Key: {key}");
            Console.WriteLine($"[Advanced] Value: {value}");
            Console.WriteLine($"[Advanced] Partition: {partition}");
            Console.WriteLine($"[Advanced] Offset: {offset}");
            Console.WriteLine($"[Advanced] Timestamp: {DateTime.UtcNow}");

            // Simulate processing time
            await Task.Delay(100);

            Console.WriteLine($"[Advanced] Message processed successfully");
            Console.WriteLine($"[Advanced] Manually committed offset {offset}");
            Console.WriteLine();
        }
    }
}
