// a big slug of initial code from google gemini

#include <mpi.h>
#include <stdio.h>      // For printf, perror
#include <unistd.h>     // For open, close, fcntl
#include <fcntl.h>      // For fcntl flags like F_DUPFD_CLOEXEC, O_RDONLY
#include <string.h>

int test_fcntl_with_dup(int fd)
{
    // Duplicate the file descriptor using F_DUPFD_CLOEXEC.
    // This finds the lowest-numbered file descriptor greater than or equal to 0
    // that is currently unused, duplicates original_fd to it, and sets the
    // close-on-exec flag (FD_CLOEXEC) on the new descriptor.
    int new_fd = fcntl(fd, F_DUPFD_CLOEXEC, 0);

    return new_fd;
}

int main(int argc, char** argv) {

    MPI_Init(&argc, &argv);
    // 1. Open a file to get a valid file descriptor.
    // gemini suggested /dev/null but darshan will ignore /dev files
    int original_fd = open(argv[1], O_CREAT|O_WRONLY, 0644);
    if (original_fd == -1) {
        perror("open failed");
        return 1;
    }

    printf("Original file descriptor: %d\n", original_fd);

    // moved this into a function to test something with strace and backtraces
    int new_fd = test_fcntl_with_dup(original_fd);
    if (new_fd == -1) {
        perror("fcntl with F_DUPFD_CLOEXEC failed");
        close(original_fd);
        return 1;
    }


    printf("New (duplicated) file descriptor: %d\n", new_fd);

    // 3. Verify that the FD_CLOEXEC flag is set on the new descriptor.
    int flags = fcntl(new_fd, F_GETFD);
    if (flags == -1) {
        perror("fcntl with F_GETFD failed");
    } else {
        if (flags & FD_CLOEXEC) {
            printf("Success! The FD_CLOEXEC flag is set on new_fd (%d).\n", new_fd);
        } else {
            printf("Failure! The FD_CLOEXEC flag is NOT set on new_fd (%d).\n", new_fd);
        }
    }

    const char * data = "Hello World!\n";
    int ret = write(new_fd, data, strlen(data));
    if (ret == - 1) {
        perror("writing to duplicated fd");
        return 1;
    } else {
        if (ret == strlen(data))
            printf("Success! Wrote %d bytes to file\n", ret);
    }

    // 4. Clean up by closing both file descriptors.
    close(original_fd);
    close(new_fd);

    MPI_Finalize();
    return 0;
}
