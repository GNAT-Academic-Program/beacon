package body Beacon.Transport.Loopback is

   protected body Frame_Queue is

      procedure Put (Frame : Wire.Byte_Array) is
      begin
         if Frames.Is_Full (Q) then
            Drops := (if Drops = Natural'Last then Drops else Drops + 1);
         else
            declare
               S : Slot := (Length => Frame'Length, Data => [others => 0]);
            begin
               S.Data (1 .. Frame'Length) := Frame;
               Frames.Push (Q, S);
               Empty := False;
            end;
         end if;
      end Put;

      entry Take (Frame : out Wire.Byte_Array; Count : out Natural)
        when not Empty
      is
         S : Slot;
      begin
         Frames.Pop (Q, S);
         Empty := Frames.Is_Empty (Q);
         Frame (Frame'First .. Frame'First + S.Length - 1) := S.Data (1 .. S.Length);
         Count := S.Length;
      end Take;

      function Drop_Count return Natural is (Drops);

   end Frame_Queue;

   overriding procedure Send
     (T : in out Loopback_Transport; Frame : Wire.Byte_Array) is
   begin
      T.Queue.Put (Frame);
   end Send;

   overriding procedure Receive
     (T       : in out Loopback_Transport;
      Frame   : out Wire.Byte_Array;
      Count   : out Natural;
      Timeout : Duration) is
   begin
      Count := 0;
      select
         T.Queue.Take (Frame, Count);
      or
         delay Timeout;
      end select;
   end Receive;

   function Dropped_Frames (T : Loopback_Transport) return Natural is
     (T.Queue.Drop_Count);

end Beacon.Transport.Loopback;
