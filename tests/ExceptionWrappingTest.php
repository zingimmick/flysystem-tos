<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use League\Flysystem\Config;
use League\Flysystem\UnableToCheckDirectoryExistence;
use League\Flysystem\UnableToCheckFileExistence;
use League\Flysystem\UnableToCopyFile;
use League\Flysystem\UnableToCreateDirectory;
use League\Flysystem\UnableToDeleteDirectory;
use League\Flysystem\UnableToDeleteFile;
use League\Flysystem\UnableToListContents;
use League\Flysystem\UnableToMoveFile;
use League\Flysystem\UnableToProvideChecksum;
use League\Flysystem\UnableToReadFile;
use League\Flysystem\UnableToRetrieveMetadata;
use League\Flysystem\UnableToSetVisibility;
use League\Flysystem\UnableToWriteFile;
use League\Flysystem\Visibility;
use Tos\Exception\TosClientException;
use Tos\Exception\TosServerException;
use Tos\Model\ListedObject;
use Tos\Model\ListObjectsOutput;
use Tos\Model\RequestInfo;
use Tos\TosClient;
use Zing\Flysystem\Tos\TosAdapter;

/**
 * @internal
 */
final class ExceptionWrappingTest extends TestCase
{
    /**
     * @var \Mockery\MockInterface&\Tos\TosClient
     */
    private $client;

    private TosAdapter $tosAdapter;

    protected function setUp(): void
    {
        parent::setUp();

        $this->client = \Mockery::mock(TosClient::class);
        $this->tosAdapter = new TosAdapter($this->client, 'test');
    }

    public function testWriteWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('putObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToWriteFile::class,
            fn () => $this->tosAdapter->write('file.txt', 'contents', new Config()),
            $exception
        );
    }

    public function testWriteStreamWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('putObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToWriteFile::class,
            fn () => $this->tosAdapter->writeStream('file.txt', $this->streamForResource('contents'), new Config()),
            $exception
        );
    }

    public function testReadAndReadStreamWrapClientException(): void
    {
        $readException = new TosClientException('connection refused');
        $this->client->shouldReceive('getObject')->once()->andThrow($readException);
        $this->assertWrappedBy(
            UnableToReadFile::class,
            fn (): string => $this->tosAdapter->read('file.txt'),
            $readException
        );

        $streamException = new TosClientException('connection reset');
        $this->client->shouldReceive('getObject')->once()->andThrow($streamException);
        $this->assertWrappedBy(
            UnableToReadFile::class,
            fn () => $this->tosAdapter->readStream('file.txt'),
            $streamException
        );
    }

    public function testDeleteWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('deleteObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToDeleteFile::class,
            fn () => $this->tosAdapter->delete('file.txt'),
            $exception
        );
    }

    public function testDeleteDirectoryWrapsClientExceptionDuringListing(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('listObjects')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToDeleteDirectory::class,
            fn () => $this->tosAdapter->deleteDirectory('dir'),
            $exception
        );
    }

    public function testDeleteDirectoryWrapsClientExceptionDuringBatchDelete(): void
    {
        $page = \Mockery::mock(ListObjectsOutput::class);
        $page->shouldReceive('getNextMarker')->andReturn('');
        $page->shouldReceive('getContents')->andReturn([new ListedObject('dir/file.txt')]);
        $page->shouldReceive('getCommonPrefixes')->andReturn([]);
        $this->client->shouldReceive('listObjects')->once()->andReturn($page);

        $exception = new TosClientException('connection reset');
        $this->client->shouldReceive('deleteMultiObjects')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToDeleteDirectory::class,
            fn () => $this->tosAdapter->deleteDirectory('dir'),
            $exception
        );
    }

    public function testCreateDirectoryWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('putObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToCreateDirectory::class,
            fn () => $this->tosAdapter->createDirectory('dir', new Config())
        );
    }

    public function testSetVisibilityWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('putObjectACL')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToSetVisibility::class,
            fn () => $this->tosAdapter->setVisibility('file.txt', Visibility::PUBLIC),
            $exception
        );
    }

    public function testVisibilityWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('getObjectACL')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToRetrieveMetadata::class,
            fn (): \League\Flysystem\FileAttributes => $this->tosAdapter->visibility('file.txt'),
            $exception
        );
    }

    public function testMetadataWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToRetrieveMetadata::class,
            fn (): \League\Flysystem\FileAttributes => $this->tosAdapter->fileSize('file.txt'),
            $exception
        );
    }

    public function testDirectoryExistsWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('listObjects')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToCheckDirectoryExistence::class,
            fn (): bool => $this->tosAdapter->directoryExists('dir'),
            $exception
        );
    }

    public function testListContentsWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('listObjects')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToListContents::class,
            fn (): array => iterator_to_array($this->tosAdapter->listContents('dir', true)),
            $exception
        );
    }

    public function testCopyWrapsClientException(): void
    {
        $visibilityException = new TosClientException('connection timed out');
        $this->client->shouldReceive('getObjectACL')->once()->andThrow($visibilityException);
        $this->assertWrappedBy(
            UnableToCopyFile::class,
            fn () => $this->tosAdapter->copy('source.txt', 'destination.txt', new Config())
        );

        $copyException = new TosClientException('connection reset');
        $this->client->shouldReceive('copyObject')->once()->andThrow($copyException);
        $this->assertWrappedBy(
            UnableToCopyFile::class,
            fn () => $this->tosAdapter->copy('source.txt', 'destination.txt', new Config([
                'retain_visibility' => false,
            ])),
            $copyException
        );
    }

    public function testMoveWrapsClientException(): void
    {
        $exception = new TosClientException('connection reset');
        $this->client->shouldReceive('getObjectACL')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToMoveFile::class,
            fn () => $this->tosAdapter->move('source.txt', 'destination.txt', new Config())
        );
    }

    public function testFileExistsWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToCheckFileExistence::class,
            fn (): bool => $this->tosAdapter->fileExists('file.txt'),
            $exception
        );
    }

    public function testFileExistsWrapsServerExceptionOtherThanNotFound(): void
    {
        $exception = $this->serverException(403, 'AccessDenied', 'Access denied.');
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToCheckFileExistence::class,
            fn (): bool => $this->tosAdapter->fileExists('file.txt'),
            $exception
        );
    }

    public function testFileExistsReturnsFalseWhenObjectIsNotFound(): void
    {
        $exception = $this->serverException(404, 'NoSuchKey', 'The specified key does not exist.');
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertFalse($this->tosAdapter->fileExists('missing.txt'));
    }

    public function testFileExistsReturnsFalseWhenHeadResponseReportsNoSuchKey(): void
    {
        $exception = $this->serverException(404, '', '', [
            'x-tos-ec' => ['0017-00000003'],
        ]);
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertFalse($this->tosAdapter->fileExists('missing.txt'));
    }

    public function testFileExistsWrapsServerExceptionWhenBucketDoesNotExist(): void
    {
        $exception = $this->serverException(404, '', '', [
            'x-tos-ec' => ['0006-00000001'],
        ]);
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToCheckFileExistence::class,
            fn (): bool => $this->tosAdapter->fileExists('file.txt'),
            $exception
        );
    }

    public function testChecksumWrapsClientException(): void
    {
        $exception = new TosClientException('connection timed out');
        $this->client->shouldReceive('headObject')->once()->andThrow($exception);

        $this->assertWrappedBy(
            UnableToProvideChecksum::class,
            fn (): string => $this->tosAdapter->checksum('file.txt', new Config()),
            null
        );
    }

    /**
     * @param class-string<\Throwable> $expectedException
     * @param callable(): mixed $operation
     */
    private function assertWrappedBy(string $expectedException, callable $operation, ?\Throwable $previous = null): void
    {
        try {
            $operation();
        } catch (\Throwable $exception) {
            $this->assertInstanceOf($expectedException, $exception);
            if ($previous instanceof \Throwable) {
                $this->assertSame($previous, $exception->getPrevious());
            }

            return;
        }

        $this->fail('Expected ' . $expectedException . ' to be thrown.');
    }

    /**
     * @param array<string, string[]> $headers
     */
    private function serverException(
        int $statusCode,
        string $errorCode,
        string $message,
        array $headers = []
    ): TosServerException
    {
        $requestInfo = new RequestInfo('request-id', 'id2', $statusCode, $headers);

        return new TosServerException($requestInfo, $errorCode, $message);
    }
}
