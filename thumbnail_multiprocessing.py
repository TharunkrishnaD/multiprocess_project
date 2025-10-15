import os
from multiprocessing import Process, Queue
from PIL import Image
import io

PRODUCER_DIR = "producer"
CONSUMER_DIR = "consumer"


def create_thumbnail(image_path):
    """Create a thumbnail image and return its bytes."""
    with Image.open(image_path) as img:
        img.thumbnail((128, 128))
        buf = io.BytesIO()
        img.save(buf, format="JPEG")
        return buf.getvalue()


def producer_task(queue):
    """Read images, convert to thumbnails, and put them into the queue."""
    if not os.path.exists(PRODUCER_DIR):
        print(f"Directory '{PRODUCER_DIR}' not found!")
        return

    for filename in os.listdir(PRODUCER_DIR):
        if filename.lower().endswith((".jpg", ".jpeg", ".png")):
            image_path = os.path.join(PRODUCER_DIR, filename)
            try:
                thumb_bytes = create_thumbnail(image_path)
                queue.put((filename, thumb_bytes))
            except Exception as e:
                print(f"Error processing {filename}: {e}")

    # Signal the consumer that we’re done
    queue.put(None)
    print("Producer finished creating all thumbnails.")


def consumer_task(queue):
    """Read thumbnails from queue and save them."""
    if not os.path.exists(CONSUMER_DIR):
        os.makedirs(CONSUMER_DIR)

    while True:
        item = queue.get()
        print(item)
        # processing done when None is received
        if item is None:
            break
        filename, thumb_bytes = item
        thumb_name = f"{os.path.splitext(filename)[0]}-thumbnail.jpg"
        save_path = os.path.join(CONSUMER_DIR, thumb_name)

        with open(save_path, "wb") as f:
            f.write(thumb_bytes)


def main():
    queue = Queue()

    # Create processes
    producer = Process(target=producer_task, args=(queue,))
    consumer = Process(target=consumer_task, args=(queue,))

    # Start processes
    producer.start()
    consumer.start()

    # Wait for both to finish
    producer.join()
    consumer.join()

    print("Successfully converted images into thumbnails.")


if __name__ == "__main__":
    main()
