<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use League\Flysystem\ChecksumAlgoIsNotSupported;
use League\Flysystem\Config;
use Tos\Model\Constant;
use Tos\Model\HeadObjectInput;
use Tos\Model\HeadObjectOutput;
use Tos\TosClient;
use Zing\Flysystem\Tos\TosAdapter;

/**
 * @internal
 */
final class ChecksumTest extends TestCase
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

    public function testDefaultAlgorithmReturnsEtag(): void
    {
        $this->mockChecksumMetadata();

        $this->assertSame('a1b2c3', $this->tosAdapter->checksum('file.txt', new Config()));
    }

    public function testLowercaseEtagIsSupported(): void
    {
        $this->mockChecksumMetadata();

        $this->assertSame('a1b2c3', $this->tosAdapter->checksum('file.txt', new Config([
            'checksum_algo' => 'etag',
        ])));
    }

    public function testMixedCaseEtagIsSupported(): void
    {
        $this->mockChecksumMetadata();

        $this->assertSame('a1b2c3', $this->tosAdapter->checksum('file.txt', new Config([
            'checksum_algo' => 'Etag',
        ])));
    }

    public function testUppercaseEtagIsSupported(): void
    {
        $this->mockChecksumMetadata();

        $this->assertSame('a1b2c3', $this->tosAdapter->checksum('file.txt', new Config([
            'checksum_algo' => Constant::HeaderETag,
        ])));
    }

    public function testUnsupportedAlgorithmIsRejected(): void
    {
        $this->expectException(ChecksumAlgoIsNotSupported::class);

        $this->tosAdapter->checksum('file.txt', new Config([
            'checksum_algo' => 'md5',
        ]));
    }

    private function mockChecksumMetadata(): void
    {
        $output = \Mockery::mock(HeadObjectOutput::class);
        $output->shouldReceive('getContentLength')
            ->andReturn(9);
        $output->shouldReceive('getLastModified')
            ->andReturn(1_622_443_952);
        $output->shouldReceive('getContentType')
            ->andReturn('text/plain');
        $output->shouldReceive('getETag')
            ->andReturn('"A1B2C3"');
        $output->shouldReceive('getStorageClass')
            ->andReturn('STANDARD');
        $this->client->shouldReceive('headObject')
            ->once()
            ->withArgs([
                \Mockery::on(static function (HeadObjectInput $headObjectInput): bool {
                    if ($headObjectInput->getBucket() !== 'test') {
                        return false;
                    }

                    return $headObjectInput->getKey() === 'file.txt';
                }),
            ])
            ->andReturn($output);
    }
}
