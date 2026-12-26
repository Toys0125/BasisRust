// Thin substitutes for Unity's transport and profiler. The ownership API,
// release receiver and result type are compiled from the selected Basis revision.
using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Basis.Scripts.Networking;
using Basis.Scripts.Networking.NetworkedAvatar;
using static SerializableBasis;

static class Program
{
    static void Require(bool ok, string message)
    {
        if (!ok) throw new Exception(message);
    }

    static void NoListeners() =>
        Require(BasisNetworkPlayer.OnOwnershipReleased == null &&
                BasisNetworkPlayer.OnOwnershipTransfer == null, "leaked event handler");

    static async Task Main()
    {
        var peer = BasisNetworkConnection.LocalPlayerPeer = new TestPeer();
        BasisNetworkPlayers.OwnershipPairing.Add("ball", 7);
        var request = BasisNetworkOwnership.RemoveOwnershipAsync("ball", 1000);
        Require(peer.Last.ownershipID == "ball" && peer.Last.playerIdMessage.playerID == 7, "bad request");
        Receiver.HandleOwnershipRemove(new NetPacketReader("other"));
        BasisNetworkPlayer.OnOwnershipTransfer?.Invoke("ball", 3, false);
        Receiver.HandleOwnershipRemove(new NetPacketReader("ball"));
        var release = await request;
        Require(release.Success && release.PlayerId == 7 && !BasisNetworkPlayers.OwnershipPairing.ContainsKey("ball"),
            "matching release was missed or a transfer was mistaken for a release");
        NoListeners();

        // Two back-to-back releases must both get a request on the wire and
        // complete independently even when replies arrive in reverse order.
        var first = BasisNetworkOwnership.RemoveOwnershipAsync("first", 1000);
        var second = BasisNetworkOwnership.RemoveOwnershipAsync("second", 1000);
        Receiver.HandleOwnershipRemove(new NetPacketReader("second"));
        Require((await second).Success && !first.IsCompleted, "overlapping releases crossed");
        Receiver.HandleOwnershipRemove(new NetPacketReader("first"));
        Require((await first).Success, "release required an unrelated transfer");
        NoListeners();

        var pending = BasisNetworkOwnership.RemoveOwnershipAsync("missing", 40);
        Receiver.HandleOwnershipRemove(new NetPacketReader("other"));
        Require(!(await pending).Success, "unrelated release completed the task");
        NoListeners();

        peer.Fail = true;
        try
        {
            await BasisNetworkOwnership.RemoveOwnershipAsync("failure");
            throw new Exception("send error was lost");
        }
        catch (InvalidOperationException) { }
        NoListeners();

        peer.Fail = false;
        var stale = BasisNetworkOwnership.RemoveOwnershipAsync("old", 40);
        BasisNetworkConnection.LocalPlayerPeer = new TestPeer();
        Receiver.HandleOwnershipRemove(new NetPacketReader("old"));
        Require(!(await stale).Success, "another connection satisfied an old request");
        NoListeners();

        BasisNetworkConnection.LocalPlayerPeer = null;
        Require(!(await BasisNetworkOwnership.RemoveOwnershipAsync("offline")).Success, "missing peer succeeded");
        NoListeners();
        Console.WriteLine("Ownership release, transfer isolation, timeout, send failure, reconnect and offline checks passed.");
    }
}

namespace UnityEngine { }
namespace DarkRift.Basis_Common.Serializable { public static class SerializableBasis { } }
namespace Basis.Network.Core
{
    public static class BasisNetworkCommons
    {
        public const byte GetCurrentOwnerRequestChannel = 19, ChangeCurrentOwnerRequestChannel = 20, RemoveCurrentOwnerRequestChannel = 21;
    }
}
namespace Basis.Scripts.Networking.NetworkedAvatar
{
    public static class BasisNetworkPlayer
    {
        public static Action<string> OnOwnershipReleased;
        public static Action<string, ushort, bool> OnOwnershipTransfer;
    }
}
namespace Basis.Scripts.Networking
{
    public static class BasisNetworkPlayers
    {
        public static readonly Dictionary<string, ushort> OwnershipPairing = new();
    }
    public static class BasisNetworkConnection
    {
        public static TestPeer LocalPlayerPeer;
        public static bool TryGetLocalPlayerID(out ushort id) { id = 7; return LocalPlayerPeer != null; }
    }
}
namespace Basis.Scripts.Profiler
{
    public enum BasisNetworkProfilerCounter { OwnershipTransfer, RequestOwnershipTransfer }
    public static class BasisNetworkProfiler
    {
        public static void AddToCounter(BasisNetworkProfilerCounter counter, int size) { }
    }
}

public enum DeliveryMethod { ReliableSequenced, ReliableOrdered }
public sealed class TestPeer
{
    public int RemoteId => 7;
    public bool Fail;
    public OwnershipTransferMessage Last;
    public void Send(NetDataWriter data, byte channel, DeliveryMethod delivery)
    {
        if (Fail) throw new InvalidOperationException();
        if (channel != 21 || delivery != DeliveryMethod.ReliableOrdered)
            throw new Exception("release must use the reliable ordered removal channel");
        Last = data.Message;
    }
}
public sealed record NetPacketReader(string Id);
public sealed class NetDataWriter
{
    public OwnershipTransferMessage Message;
    public int Length => 1;
}
public static class SerializableBasis
{
    public struct PlayerIdMessage { public ushort playerID; }
    public struct OwnershipTransferMessage
    {
        public PlayerIdMessage playerIdMessage;
        public string ownershipID;
        public void Serialize(NetDataWriter data) => data.Message = this;
        public void Deserialize(NetPacketReader data) => ownershipID = data.Id;
    }
}
