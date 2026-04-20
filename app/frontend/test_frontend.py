import streamlit as st
import asyncio
import websockets
import time

st.set_page_config(page_title="FastAPI + Streamlit WebSockets", page_icon="⚡")

st.title("WebSocket Demo")
st.write("Communicate with the FastAPI backend in real-time.")

# Initialize session state for messages
if "messages" not in st.session_state:
    st.session_state.messages = []

# Async function to handle the connection
async def send_and_receive():
    uri = "ws://localhost:8000/ws"
    try:
        async with websockets.connect(uri) as websocket:
            # Send the message currently in the input box
            if st.session_state.user_input:
                await websocket.send(st.session_state.user_input)

                
                # Wait for the response
                response = await websocket.recv()
                st.session_state.messages.append(response)
    except Exception as e:
        st.error(f"Connection failed: {e}")

# UI Components
user_input = st.text_input("Type a message:", key="user_input")

if st.button("Send"):
    if user_input:
        asyncio.run(send_and_receive())
    else:
        st.warning("Please enter a message first!")

# Display message history
st.subheader("Message History")
for msg in reversed(st.session_state.messages):
    st.write(msg)