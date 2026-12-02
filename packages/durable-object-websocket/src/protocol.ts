/** Close code a `DurableObjectWebSocket` sends when it wakes from hibernation. The RPC session is lost: reconnect and subscribe again. */
export const SESSION_LOST_CLOSE_CODE = 4000;
export const SESSION_LOST_CLOSE_REASON = "RPC session lost after hibernation; reconnect";
