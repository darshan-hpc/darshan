import numpy as np
import sys

# Check argument for file type: 'npz' or 'npy'
filetype = sys.argv[1].lower() if len(sys.argv) > 1 else 'npy'

# Create a 1000x1000 random matrix
matrix = np.random.rand(1000, 1000)

if filetype == 'npz':
    # Save compressed npz
    np.savez_compressed('matrix.npz', matrix=matrix)
    print("Matrix saved as 'matrix.npz' (compressed)")

    # Load npz
    data = np.load('matrix.npz')
    loaded = data['matrix']
    print(f"Loaded matrix shape: {loaded.shape}")

elif filetype == 'npy':
    # Save uncompressed npy
    np.save('matrix.npy', matrix)
    print("Matrix saved as 'matrix.npy' (uncompressed)")

    # Load npy
    loaded = np.load('matrix.npy')
    print(f"Loaded matrix shape: {loaded.shape}")

else:
    print("Error: Unknown filetype argument. Use 'npy' or 'npz'.")
    sys.exit(1)

# Check equality
print("Equal?", np.array_equal(matrix, loaded))
