using gRPCClient.Models;
using Microsoft.AspNetCore.Mvc;
using System.Diagnostics;
using Grpc.Net.Client;
using System.Threading;
using Grpc.Core;
using Precub_Alexandra_Oana_Lab8;
using System;
using System.Linq;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace gRPCClient.Controllers
{
    public class HomeController : Controller
    {
        public IActionResult Index()
        {
            return View();
        }

        public IActionResult Privacy()
        {
            return View();
        }

        [HttpGet("Home/Unary/{no?}")]
        public async Task<IActionResult> Unary(int? no)
        {
            var n = no ?? 3; // default
            var channel = GrpcChannel.ForAddress("https://localhost:7150");
            var client = new Greeter.GreeterClient(channel);
            var reply = await client.SendStatusAsync(new SRequest { No = 3 });
            return View("ShowStatus", (object)ChangeToDictionary(reply));
        }

        // Server streaming: accepts starting index via route or query and optional duration in seconds
        [HttpGet("Home/ServerStreaming/{no?}")]
        public async Task<IActionResult> ServerStreaming(int? no, int? durationSeconds)
        {
            var startNo = no ?? 1;
            var duration = durationSeconds ?? 5;
            var channel = GrpcChannel.ForAddress("https://localhost:7150");
            var client = new Greeter.GreeterClient(channel);
            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            var cts = new CancellationTokenSource();
            cts.CancelAfter(TimeSpan.FromSeconds(5));
            using (var call = client.SendStatusSS(new SRequest { No = startNo }, cancellationToken:
           cts.Token))
            {
                try
                {
                    await foreach (var message in call.ResponseStream.ReadAllAsync())
                    {
                        if (message.StatusInfo.Count > 0)
                            statusDict[message.StatusInfo[0].Author] = message.StatusInfo[0].Description;
                    }
                }
                catch (RpcException ex) when (ex.StatusCode ==
               Grpc.Core.StatusCode.Cancelled)
                {
                    // Log Stream cancelled
                }
            }
            return View("ShowStatus", (object)statusDict);
        }

       
        // Client streaming: accept comma-separated statuses via route or query: /Home/ClientStreaming/3,2,4 or ?statuses=3,2,4
        [HttpGet("Home/ClientStreaming/{statuses?}")]
        public async Task<IActionResult> ClientStreaming(string? statuses)
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7150");
            var client = new Greeter.GreeterClient(channel);
            Dictionary<string, string> statusDict = new Dictionary<string, string>();

            int[] statusesArr;
            if (string.IsNullOrWhiteSpace(statuses))
            {
                statusesArr = new[] { 3, 2, 4 }; // default
            }
            else
            {
                try
                {
                    statusesArr = statuses
                        .Split(',', StringSplitOptions.RemoveEmptyEntries)
                        .Select(s => int.Parse(s.Trim()))
                        .ToArray();
                }
                catch
                {
                    statusesArr = new[] { 3, 2, 4 };
                }
            }

            using (var call = client.SendStatusCS())
            {
                foreach (var sT in statusesArr)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                await call.RequestStream.CompleteAsync();
                SResponse sRes = await call.ResponseAsync;
                foreach (StatusInfo status in sRes.StatusInfo)
                    statusDict[status.Author] = status.Description;
            }
            return View("ShowStatus", (object)statusDict);
        }

       
    

        // Bi-directional: accept comma-separated statuses similar to ClientStreaming
        [HttpGet("Home/BiDirectionalStreaming/{statuses?}")]
        public async Task<IActionResult> BiDirectionalStreaming(string? statuses)
        {
            var channel = GrpcChannel.ForAddress("https://localhost:7150");
            var client = new Greeter.GreeterClient(channel);
            Dictionary<string, string> statusDict = new Dictionary<string, string>();

            int[] statusNo;
            if (string.IsNullOrWhiteSpace(statuses))
            {
                statusNo = new[] { 3, 2, 4 };
            }
            else
            {
                try
                {
                    statusNo = statuses
                        .Split(',', StringSplitOptions.RemoveEmptyEntries)
                        .Select(s => int.Parse(s.Trim()))
                        .ToArray();
                }
                catch
                {
                    statusNo = new[] { 3, 2, 4 };
                }
            }

            using (var call = client.SendStatusBD())
            {
                var responseReaderTask = Task.Run(async () =>
                {
                    while (await call.ResponseStream.MoveNext())
                    {
                        var response = call.ResponseStream.Current;
                        foreach (StatusInfo status in response.StatusInfo)
                            statusDict[status.Author] = status.Description;
                    }
                });

                foreach (var sT in statusNo)
                {
                    await call.RequestStream.WriteAsync(new SRequest { No = sT });
                }
                await call.RequestStream.CompleteAsync();
                await responseReaderTask;
            }
            return View("ShowStatus", (object)statusDict);
        }

        private Dictionary<string, string> ChangeToDictionary(SResponse response)
        {
            Dictionary<string, string> statusDict = new Dictionary<string, string>();
            foreach (StatusInfo status in response.StatusInfo)
                statusDict.Add(status.Author, status.Description);
            return statusDict;
        }

        [ResponseCache(Duration = 0, Location = ResponseCacheLocation.None, NoStore = true)]
        public IActionResult Error()
        {
            return View(new ErrorViewModel { RequestId = Activity.Current?.Id ?? HttpContext.TraceIdentifier });
        }
    }
}