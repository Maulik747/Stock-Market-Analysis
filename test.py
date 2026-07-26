import asyncio
import time

async def toast_bread():
    print("1. Toasting bread...")
    await asyncio.sleep(2)  # Simulating a 2-second wait
    print("2. Toast is done!")
    return "Crispy Toast"

async def brew_coffee():
    print("3. Brewing coffee...")
    await asyncio.sleep(2)  # Simulating a 3-second wait
    print("4. Coffee is done!")
    return "Hot Coffee"

async def main():
    start_time = time.time()
    
    # Fire both tasks off at the same time!
    breakfast = await asyncio.gather(toast_bread(), brew_coffee())
    
    end_time = time.time()
    print(f"Breakfast served: {breakfast}")
    print(f"Total time taken: {end_time - start_time:.2f} seconds")

asyncio.run(main())